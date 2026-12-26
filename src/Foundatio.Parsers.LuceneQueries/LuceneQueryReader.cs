using System;
using System.Buffers;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Pegasus.Common;

namespace Foundatio.Parsers.LuceneQueries;

/// <summary>
/// Reads a query into a tree in one pass. It replaces a parser that was generated from a grammar, and it has to
/// give the same trees and the same errors as that parser did: the tests keep the grammar and compare the two.
/// </summary>
internal ref struct LuceneQueryReader
{
    private const string OperatorAfterFieldName = "Place '+', '-', '!', or 'NOT' before the field name, not after ':'. Quote or escape literal values.";

    private static readonly SearchValues<char> s_whitespace = SearchValues.Create(" \t\r\n\f");
    private static readonly SearchValues<char> s_termEnd = SearchValues.Create(": \\\t\r\n\f{}()\"^~[]");
    private static readonly SearchValues<char> s_rangeTermEnd = SearchValues.Create(".: \\\t\r\n\f{}()\"^~[]");
    private static readonly SearchValues<char> s_escapable = SearchValues.Create(" +-!(){}[]^\"~*?:\\/");

    private readonly string _query;
    private readonly string? _fileName;
    private readonly List<(string Name, int Start, int End)>? _lexicalElements;
    private int _position;

    private LuceneQueryReader(string query, string? fileName, List<(string Name, int Start, int End)>? lexicalElements)
    {
        _query = query;
        _fileName = fileName;
        _lexicalElements = lexicalElements;
    }

    /// <summary>Reads a whole query.</summary>
    /// <param name="query">The query to read.</param>
    /// <param name="fileName">A name for the query, which the position of an error carries.</param>
    /// <param name="lexicalElements">When given, receives the field names, operators, prefixes and range delimiters in the order they end.</param>
    /// <exception cref="FormatException">The query is not valid. <c>Data["cursor"]</c> holds the position of the error.</exception>
    public static GroupNode Read(string query, string? fileName = null, List<(string Name, int Start, int End)>? lexicalElements = null)
    {
        var reader = new LuceneQueryReader(query, fileName, lexicalElements);
        reader.SkipWhitespace();
        var root = reader.ReadClauses();
        reader.SkipWhitespace();
        reader.ExpectEnd();

        return root ?? new GroupNode();
    }

    private readonly char Current => PeekAt(_position);

    private readonly int LexicalElementCount => _lexicalElements?.Count ?? 0;

    /// <summary>
    /// Reads clauses up to a closing parenthesis or the end of the query and nests them to the right, so
    /// <c>a OR b AND c</c> becomes <c>a OR (b AND c)</c>.
    /// </summary>
    private GroupNode? ReadClauses()
    {
        // An operator can only come first when nothing follows it.
        if (TryReadOperator(out var op))
        {
            ExpectEnd();
            return new GroupNode { Operator = op };
        }

        GroupNode? root = null;
        GroupNode? last = null;
        IQueryNode? pending = null;
        while (ReadClause() is { } clause)
        {
            if (pending is not null)
            {
                var group = new GroupNode { Left = pending, Operator = op };
                if (last is null)
                    root = group;
                else
                    last.Right = group;

                last = group;
            }

            pending = clause;

            // Two operators in a row are only allowed at the end, where both are ignored.
            if (TryReadOperator(out op) && TryReadOperator(out _))
            {
                ExpectEnd();
                break;
            }
        }

        if (pending is null)
            return null;

        if (last is null)
            return new GroupNode { Left = pending };

        last.Right = pending;
        return root;
    }

    private IFieldQueryNode? ReadClause()
    {
        if (_position == _query.Length || Current is ')')
            return null;

        int start = _position;
        int lexicalElementCount = LexicalElementCount;
        bool isNegated = TryReadNot();
        int prefixStart = _position;
        string? prefix = ReadPrefix();

        bool hasFieldName = false;
        var node = ReadExistsOrMissing() ?? ReadFieldClause(prefix is null ? _position : prefixStart, out hasFieldName);
        if (node is null && !hasFieldName)
        {
            node = ReadGroup() ?? (IFieldQueryNode?)ReadRange();
            if (node is null)
            {
                // A term without a field name can have a NOT and a prefix of its own: NOT NOT a, NOT -a.
                if (prefix is null && TryReadNot())
                {
                    isNegated = true;
                    prefix = ReadPrefix();
                }

                node = ReadTerm();
            }
        }

        if (node is null)
        {
            Rewind(start, lexicalElementCount);
            return null;
        }

        node.Prefix = prefix;

        // Callers can see whether IsNegated is false or was never set, so each kind of clause keeps the value it
        // has always had: only these record an explicit false.
        if (isNegated || node is ExistsNode or MissingNode || (node is TermRangeNode && prefix is not null))
            node.IsNegated = isNegated;

        SkipWhitespace();
        return node;
    }

    /// <summary>Reads <c>name:value</c>, where the value is a range, a group or a term.</summary>
    /// <param name="lexicalStart">Where the field name starts for the lexical elements, which count a prefix as part of it.</param>
    /// <param name="hasFieldName">Whether a field name was read, even if no value followed it.</param>
    private IFieldQueryNode? ReadFieldClause(int lexicalStart, out bool hasFieldName)
    {
        int start = _position;
        int lexicalElementCount = LexicalElementCount;
        string? field = ReadFieldName();
        hasFieldName = field is not null;
        if (field is null)
            return null;

        int fieldEnd = _position;
        AddLexicalElement("fieldname", lexicalStart, fieldEnd);
        if (Current is '+' or '-' or '!' || StartsWithNot())
            throw CreateError(OperatorAfterFieldName, _position);

        IFieldQueryNode? node = ReadRange();
        if (node is null && field[0] is '<' or '>')
        {
            // The name itself reads as a comparison, such as >5 in ">5:x", and that reading wins unless a range follows the name.
            int valueStart = _position;
            Rewind(start, lexicalElementCount);
            if (ReadRange() is { } comparison)
            {
                comparison.IsNegated = false;
                return comparison;
            }

            _position = valueStart;
            AddLexicalElement("fieldname", lexicalStart, fieldEnd);
        }

        node ??= ReadGroup() ?? (IFieldQueryNode?)ReadTerm();
        if (node is null)
            return null;

        node.Field = field;
        if (node is GroupNode or TermRangeNode)
            node.IsNegated = false;

        return node;
    }

    private GroupNode? ReadGroup()
    {
        if (Current is not '(')
            return null;

        int start = _position;
        int lexicalElementCount = LexicalElementCount;
        _position++;

        // Every nested group needs stack. The inner exception tells a caller that the query itself can be valid.
        if (!RuntimeHelpers.TryEnsureSufficientExecutionStack())
            throw CreateError("Group expressions are nested too deeply", _position, new InsufficientExecutionStackException());

        SkipWhitespace();
        var group = ReadClauses();
        if (group is null)
        {
            Rewind(start, lexicalElementCount);
            return null;
        }

        SkipWhitespace();
        if (Current is not ')')
            throw CreateError("Missing closing paren ')' for group expression", _position);

        _position++;
        group.HasParens = true;
        if (ReadBoost() is { } boost)
            group.Boost = boost;

        return group;
    }

    private IFieldQueryNode? ReadExistsOrMissing()
    {
        if (Current is not '_')
            return null;

        var remaining = _query.AsSpan(_position);
        bool isExists = remaining.StartsWith("_exists_");
        if (!isExists && !remaining.StartsWith("_missing_"))
            return null;

        int start = _position;
        _position += isExists ? "_exists_".Length : "_missing_".Length;
        SkipWhitespace();
        if (Current is ':')
        {
            _position++;
            SkipWhitespace();
            if (ReadText(FindTermEnd(_position, s_termEnd)) is { } field)
                return isExists ? new ExistsNode { Field = field } : new MissingNode { Field = field };
        }

        _position = start;
        return null;
    }

    /// <summary>Reads a name and the colon after it, or nothing when no colon follows.</summary>
    private string? ReadFieldName()
    {
        int end = FindTermEnd(_position, s_termEnd);
        int colon = FindWhitespaceEnd(end);
        if (end == _position || PeekAt(colon) is not ':')
            return null;

        string field = _query[_position..end];
        _position = colon + 1;
        SkipWhitespace();

        return field;
    }

    private TermNode? ReadTerm()
    {
        if (TryReadOperator(out var op))
            throw CreateError($"Unexpected operator '{op}'.", _position);

        TermNode term;
        if (ReadQuoted() is { } quoted)
            term = new TermNode { Term = quoted, IsQuotedTerm = true };
        else if (ReadRegex() is { } regex)
            term = new TermNode { Term = regex, IsRegexTerm = true };
        else if (ReadText(FindTermEnd(_position, s_termEnd)) is { } text)
            term = new TermNode { Term = text };
        else
            return null;

        term.Proximity = ReadProximity();
        term.Boost = ReadBoost();

        return term;
    }

    /// <summary>Reads <c>[1 TO 5]</c>, <c>{1..5}</c> or a comparison such as <c>&gt;=5</c>, with its proximity and boost.</summary>
    private TermRangeNode? ReadRange()
    {
        int start = _position;
        int lexicalElementCount = LexicalElementCount;
        var range = Current switch
        {
            '[' or '{' => ReadBracketedRange(),
            '<' or '>' => ReadComparison(),
            _ => null
        };

        if (range is null)
        {
            Rewind(start, lexicalElementCount);
            return null;
        }

        range.Proximity = ReadProximity();
        range.Boost = ReadBoost();

        return range;
    }

    private TermRangeNode? ReadBracketedRange()
    {
        bool isMinInclusive = Current is '[';
        _position++;
        SkipWhitespace();
        string? min = ReadRangeTerm(out bool isMinQuoted);
        if (min is null)
            return null;

        int delimiterStart = _position;
        SkipWhitespace();
        var remaining = _query.AsSpan(_position);
        bool hasSpace = _position > delimiterStart;
        bool isWordDelimiter = hasSpace && remaining.StartsWith("TO") && IsWhitespace(PeekAt(_position + 2));
        if (!isWordDelimiter && !remaining.StartsWith(".."))
            return null;

        _position += 2;
        SkipWhitespace();
        string delimiter = _query[delimiterStart.._position];
        AddLexicalElement("range_delimiter_exp", delimiterStart, _position);

        string? max = ReadRangeTerm(out bool isMaxQuoted);
        if (max is null)
            return null;

        SkipWhitespace();
        if (Current is not (']' or '}'))
            return null;

        bool isMaxInclusive = Current is ']';
        _position++;

        return new TermRangeNode
        {
            Min = min,
            IsMinQuotedTerm = isMinQuoted,
            MinInclusive = isMinInclusive,
            Max = max,
            IsMaxQuotedTerm = isMaxQuoted,
            MaxInclusive = isMaxInclusive,
            Delimiter = delimiter
        };
    }

    private TermRangeNode? ReadComparison()
    {
        bool isMin = Current is '>';
        bool isInclusive = PeekAt(_position + 1) is '=';
        _position += isInclusive ? 2 : 1;
        SkipWhitespace();
        string? value = ReadRangeTerm(out bool isQuoted);
        if (value is null)
            return null;

        return new TermRangeNode
        {
            Min = isMin ? value : null,
            MinInclusive = isMin && isInclusive,
            IsMinQuotedTerm = isMin && isQuoted,
            Max = isMin ? null : value,
            MaxInclusive = !isMin && isInclusive,
            IsMaxQuotedTerm = !isMin && isQuoted,
            Operator = isMin ? (isInclusive ? ">=" : ">") : (isInclusive ? "<=" : "<")
        };
    }

    private string? ReadRangeTerm(out bool isQuoted)
    {
        string? quoted = ReadQuoted();
        isQuoted = quoted is not null;

        return quoted ?? ReadText(FindTermEnd(_position, s_rangeTermEnd));
    }

    /// <summary>Reads <c>~2</c>. A <c>~</c> without a value gives an empty proximity.</summary>
    private string? ReadProximity()
    {
        if (Current is not '~')
            return null;

        _position++;
        return ReadText(FindTermEnd(_position, s_termEnd)) ?? String.Empty;
    }

    /// <summary>Reads <c>^2</c> or <c>^"2"</c>. A <c>^</c> without a value is left unread.</summary>
    private string? ReadBoost()
    {
        if (Current is not '^')
            return null;

        _position++;
        string? boost = ReadQuoted() ?? ReadText(FindTermEnd(_position, s_termEnd));
        if (boost is null)
            _position--;

        return boost;
    }

    /// <summary>Reads <c>+</c>, <c>-</c> or <c>!</c> when the clause follows it directly.</summary>
    private string? ReadPrefix()
    {
        if (Current is not ('+' or '-' or '!') || IsWhitespace(PeekAt(_position + 1)))
            return null;

        AddLexicalElement("prefix_operator", _position, _position + 1);
        return _query[_position++] switch
        {
            '+' => "+",
            '-' => "-",
            _ => "!"
        };
    }

    private readonly bool StartsWithNot()
    {
        return _query.AsSpan(_position).StartsWith("NOT") && IsWhitespace(PeekAt(_position + 3));
    }

    private bool TryReadNot()
    {
        if (!StartsWithNot())
            return false;

        _position += 3;
        SkipWhitespace();

        return true;
    }

    /// <summary>Reads <c>AND</c>, <c>OR</c>, <c>&amp;&amp;</c> or <c>||</c> with the space that has to follow it, and any space before it.</summary>
    private bool TryReadOperator(out GroupOperator op)
    {
        op = GroupOperator.Default;
        int start = FindWhitespaceEnd(_position);
        if (PeekAt(start) is not ('A' or 'O' or '&' or '|'))
            return false;

        var remaining = _query.AsSpan(start);
        int length = 2;
        if (remaining.StartsWith("OR") || remaining.StartsWith("||"))
            op = GroupOperator.Or;
        else if (remaining.StartsWith("&&"))
            op = GroupOperator.And;
        else if (remaining.StartsWith("AND"))
            (op, length) = (GroupOperator.And, 3);

        if (op is GroupOperator.Default || !IsWhitespace(PeekAt(start + length)))
        {
            op = GroupOperator.Default;
            return false;
        }

        AddLexicalElement("operator", start, start + length);
        _position = start + length;
        SkipWhitespace();

        return true;
    }

    private string? ReadQuoted()
    {
        return Current is '"' ? ReadDelimited('"', minLength: 0, "Unterminated quoted string") : null;
    }

    private string? ReadRegex()
    {
        return Current is '/' ? ReadDelimited('/', minLength: 1, "Unterminated regex") : null;
    }

    /// <summary>
    /// Reads the text between two delimiters. A delimiter after a backslash belongs to the text. Text shorter than
    /// <paramref name="minLength"/> is not read at all, so <c>//</c> is an ordinary term.
    /// </summary>
    private string? ReadDelimited(char delimiter, int minLength, string unterminatedMessage)
    {
        int start = _position + 1;
        int end = start;
        while (true)
        {
            int length = _query.AsSpan(end).IndexOf(delimiter);
            if (length < 0)
            {
                if (_query.Length - start < minLength)
                    return null;

                throw CreateError(unterminatedMessage, _query.Length);
            }

            end += length;
            if (end == start || _query[end - 1] is not '\\')
                break;

            end++;
        }

        if (end - start < minLength)
            return null;

        _position = end + 1;
        return _query[start..end];
    }

    private string? ReadText(int end)
    {
        if (end == _position)
            return null;

        string text = _query[_position..end];
        _position = end;

        return text;
    }

    private readonly int FindTermEnd(int index, SearchValues<char> terminators)
    {
        while (true)
        {
            int length = _query.AsSpan(index).IndexOfAny(terminators);
            if (length < 0)
                return _query.Length;

            index += length;
            if (index + 1 == _query.Length)
                return index;

            // A backslash keeps the character it escapes in the term. In a range value a dot keeps the character
            // after it, whatever that is, unless it is another dot: two dots separate the minimum and the maximum.
            char next = _query[index + 1];
            bool isTextPair = _query[index] switch
            {
                '\\' => s_escapable.Contains(next),
                '.' => next is not '.',
                _ => false
            };

            if (!isTextPair)
                return index;

            index += 2;
        }
    }

    private readonly void ExpectEnd()
    {
        if (_position < _query.Length)
            throw CreateError($"Unexpected character '{Current}'.", _position + 1);
    }

    private readonly FormatException CreateError(string message, int position, Exception? innerException = null)
    {
        var exception = new FormatException(message, innerException);
        exception.Data["cursor"] = new Cursor(_query, position, _fileName);

        return exception;
    }

    private readonly void AddLexicalElement(string name, int start, int end)
    {
        _lexicalElements?.Add((name, start, end));
    }

    /// <summary>Goes back to where a clause started and forgets the lexical elements read since then.</summary>
    private void Rewind(int position, int lexicalElementCount)
    {
        _position = position;
        if (_lexicalElements is not null && _lexicalElements.Count > lexicalElementCount)
            _lexicalElements.RemoveRange(lexicalElementCount, _lexicalElements.Count - lexicalElementCount);
    }

    private readonly int FindWhitespaceEnd(int index)
    {
        if (!IsWhitespace(PeekAt(index)))
            return index;

        int length = _query.AsSpan(index).IndexOfAnyExcept(s_whitespace);
        return length < 0 ? _query.Length : index + length;
    }

    private void SkipWhitespace()
    {
        _position = FindWhitespaceEnd(_position);
    }

    private static bool IsWhitespace(char value)
    {
        return s_whitespace.Contains(value);
    }

    private readonly char PeekAt(int index)
    {
        return index < _query.Length ? _query[index] : '\0';
    }
}
