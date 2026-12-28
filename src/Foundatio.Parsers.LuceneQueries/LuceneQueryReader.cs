using System;
using System.Buffers;
using System.Runtime.CompilerServices;
using Foundatio.Parsers.LuceneQueries.Nodes;

namespace Foundatio.Parsers.LuceneQueries;

/// <summary>
/// Reads ordinary queries much faster than the generated parser. <c>LuceneQueryParser.peg</c> still defines the syntax:
/// this reader must build the same tree, and it returns <c>null</c> for anything invalid or unusual so that the grammar
/// handles it and reports the errors.
/// </summary>
internal ref struct LuceneQueryReader
{
    private static readonly SearchValues<char> s_whitespace = SearchValues.Create(" \t\r\n\f");
    private static readonly SearchValues<char> s_termEnd = SearchValues.Create(": \\\t\r\n\f{}()\"^~[]");
    private static readonly SearchValues<char> s_rangeTermEnd = SearchValues.Create(".: \\\t\r\n\f{}()\"^~[]");
    private static readonly SearchValues<char> s_escapable = SearchValues.Create(" +-!(){}[]^\"~*?:\\/");

    private readonly string _query;
    private int _position;

    private LuceneQueryReader(string query)
    {
        _query = query;
    }

    public static GroupNode? Read(string? query)
    {
        if (String.IsNullOrEmpty(query))
            return null;

        var reader = new LuceneQueryReader(query);
        reader.SkipWhitespace();
        var node = reader.ReadClauses();

        return reader._position == query.Length ? node : null;
    }

    private readonly char Current => PeekAt(_position);

    /// <summary>Reads clauses up to a closing parenthesis or the end of the query.</summary>
    private GroupNode? ReadClauses()
    {
        var root = new GroupNode();
        var group = root;
        while (true)
        {
            // Leading, repeated and trailing operators are left to the grammar.
            if (TryReadOperator(out _))
                return null;

            var clause = ReadClause();
            if (clause is null)
                return null;

            SkipWhitespace();
            bool hasOperator = TryReadOperator(out var op);
            bool isLast = _position == _query.Length || Current is ')';
            if (isLast && hasOperator)
                return null;

            if (isLast && group.Parent is GroupNode parent)
            {
                // The last two clauses share a group.
                parent.Right = clause;
                return root;
            }

            group.Left = clause;
            if (isLast)
                return root;

            var next = new GroupNode();
            group.Operator = op;
            group.Right = next;
            group = next;
        }
    }

    private IFieldQueryNode? ReadClause()
    {
        bool isNegated = TryReadNot();
        string? prefix = null;
        if (Current is '+' or '-' or '!')
        {
            prefix = Current switch { '+' => "+", '-' => "-", _ => "!" };
            _position++;
            if (_position == _query.Length || IsWhitespace(Current))
                return null;
        }

        if (Current is '_' && TryReadExistsOrMissing(isNegated, prefix) is { } existsNode)
            return existsNode;

        string? field = ReadFieldName();
        if (field is not null)
        {
            // The grammar can also read these names as a range.
            if (field[0] is '<' or '>')
                return null;

            // An operator is not allowed between a field name and its value.
            if (Current is '+' or '-' or '!' || TryReadNot())
                return null;
        }

        if (Current is '(')
        {
            var group = ReadGroup();
            if (group is null)
                return null;

            group.Field = field;
            group.Prefix = prefix;
            if (isNegated || field is not null)
                group.IsNegated = isNegated;

            return group;
        }

        if (Current is '[' or '{' or '<' or '>')
        {
            var range = Current is '[' or '{' ? ReadRange() : ReadComparison();
            if (range is null || !TryReadModifiers(out string? rangeProximity, out string? rangeBoost))
                return null;

            range.Field = field;
            range.Prefix = prefix;
            range.Proximity = rangeProximity;
            range.Boost = rangeBoost;
            if (isNegated || field is not null || prefix is not null)
                range.IsNegated = isNegated;

            return range;
        }

        var term = ReadTerm();
        if (term is null || !TryReadModifiers(out string? proximity, out string? boost))
            return null;

        term.Field = field;
        term.Prefix = prefix;
        term.Proximity = proximity;
        term.Boost = boost;
        if (isNegated)
            term.IsNegated = true;

        return term;
    }

    private GroupNode? ReadGroup()
    {
        if (!RuntimeHelpers.TryEnsureSufficientExecutionStack())
            return null;

        _position++;
        SkipWhitespace();
        var group = ReadClauses();
        if (group is null || Current is not ')')
            return null;

        _position++;
        group.HasParens = true;
        if (Current is '^')
        {
            group.Boost = ReadBoost();
            if (group.Boost is null)
                return null;
        }

        return group;
    }

    private IFieldQueryNode? TryReadExistsOrMissing(bool isNegated, string? prefix)
    {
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
            string? field = ReadText(FindTermEnd(_position, s_termEnd));
            if (field is not null)
            {
                return isExists
                    ? new ExistsNode { IsNegated = isNegated, Prefix = prefix, Field = field }
                    : new MissingNode { IsNegated = isNegated, Prefix = prefix, Field = field };
            }
        }

        _position = start;
        return null;
    }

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
        if (TryReadNot() || TryReadOperator(out _))
            return null;

        if (Current is '"')
            return ReadDelimited('"') is { } quoted ? new TermNode { Term = quoted, IsQuotedTerm = true } : null;

        if (Current is '/')
            return ReadDelimited('/') is { Length: > 0 } regex ? new TermNode { Term = regex, IsRegexTerm = true } : null;

        return ReadText(FindTermEnd(_position, s_termEnd)) is { } term ? new TermNode { Term = term } : null;
    }

    private TermRangeNode? ReadRange()
    {
        var range = new TermRangeNode { MinInclusive = Current is '[' };
        _position++;
        SkipWhitespace();
        range.Min = ReadRangeTerm(out bool isMinQuoted);
        range.IsMinQuotedTerm = isMinQuoted;

        int delimiterStart = _position;
        SkipWhitespace();
        bool hasSpace = _position > delimiterStart;
        if (hasSpace && _query.AsSpan(_position).StartsWith("TO") && IsWhitespace(PeekAt(_position + 2)))
            _position += 2;
        else if (_query.AsSpan(_position).StartsWith(".."))
            _position += 2;
        else
            return null;

        SkipWhitespace();
        range.Delimiter = _query[delimiterStart.._position];
        range.Max = ReadRangeTerm(out bool isMaxQuoted);
        range.IsMaxQuotedTerm = isMaxQuoted;
        SkipWhitespace();
        if (range.Min is null || range.Max is null || Current is not (']' or '}'))
            return null;

        range.MaxInclusive = Current is ']';
        _position++;

        return range;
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
        isQuoted = Current is '"';
        return isQuoted ? ReadDelimited('"') : ReadText(FindTermEnd(_position, s_rangeTermEnd));
    }

    /// <summary>Reads an optional proximity (<c>~2</c>) followed by an optional boost (<c>^2</c>).</summary>
    private bool TryReadModifiers(out string? proximity, out string? boost)
    {
        proximity = null;
        boost = null;
        if (Current is '~')
        {
            _position++;
            proximity = ReadText(FindTermEnd(_position, s_termEnd)) ?? String.Empty;
        }

        if (Current is not '^')
            return true;

        boost = ReadBoost();
        return boost is not null;
    }

    private string? ReadBoost()
    {
        _position++;
        return Current is '"' ? ReadDelimited('"') : ReadText(FindTermEnd(_position, s_termEnd));
    }

    private bool TryReadNot()
    {
        if (!_query.AsSpan(_position).StartsWith("NOT") || !IsWhitespace(PeekAt(_position + 3)))
            return false;

        _position += 3;
        SkipWhitespace();

        return true;
    }

    private bool TryReadOperator(out GroupOperator op)
    {
        op = GroupOperator.Default;
        var remaining = _query.AsSpan(_position);
        int length = 2;
        if (remaining.StartsWith("OR") || remaining.StartsWith("||"))
            op = GroupOperator.Or;
        else if (remaining.StartsWith("&&"))
            op = GroupOperator.And;
        else if (remaining.StartsWith("AND"))
            (op, length) = (GroupOperator.And, 3);

        if (op is GroupOperator.Default || !IsWhitespace(PeekAt(_position + length)))
        {
            op = GroupOperator.Default;
            return false;
        }

        _position += length;
        SkipWhitespace();

        return true;
    }

    /// <summary>Reads text between two delimiters, or returns <c>null</c> when the closing one is missing.</summary>
    private string? ReadDelimited(char delimiter)
    {
        int start = _position + 1;
        int end = start;
        while (true)
        {
            int length = _query.AsSpan(end).IndexOf(delimiter);
            if (length < 0)
                return null;

            end += length;
            if (end == start || _query[end - 1] is not '\\')
                break;

            end++;
        }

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

            // A single dot is part of a range value, but two dots separate the minimum and the maximum.
            char next = _query[index + 1];
            bool isTextPair = _query[index] switch { '\\' => s_escapable.Contains(next), '.' => next is not '.', _ => false };
            if (!isTextPair)
                return index;

            index += 2;
        }
    }

    private readonly int FindWhitespaceEnd(int index)
    {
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
