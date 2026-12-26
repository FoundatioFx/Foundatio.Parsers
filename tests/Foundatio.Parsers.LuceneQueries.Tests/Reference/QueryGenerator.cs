using System;
using System.Collections.Generic;
using System.Text;

namespace Foundatio.Parsers.LuceneQueries.Tests.Reference;

/// <summary>
/// Makes queries for comparing two parsers. A seed always gives the same queries, and about half of them are invalid.
/// Queries stay small because the reference grammar calls itself once per clause and once per nested group.
/// </summary>
public sealed class QueryGenerator
{
    private const int MaxGroupDepth = 4;
    private const int MaxGroups = 8;
    private const int MaxClausesPerGroup = 4;
    private const int MaxFragments = 11;
    private const string MutationCharacters = ":()[]{}\"/\\^~+-!<>=.| &\tNOTRA1a*_\n";

    private static readonly string[] s_fields = ["a", "x.y", "@include", "field_1", "a\\:b", "NOTx", "ORc", "_exists_x", ">f", "-f", "é"];

    private static readonly string[] s_values =
    [
        "b", "1", "1.5", "now-1d/d", "*", "a*", "\"q r\"", "\"q \\\" r\"", "/re.x\\/y/", "NOTg", "AND1", "b\\ c", "\\-1", ">5", ">=5", "<5",
        "<=\"5\"", "[1 TO 5]", "{1..5}", "[* TO \"x y\"}", "[1 .. 2]", "2024-01-01", "a-b", "TO", ".", "and", "x\u00A0y", "\"\"", "{a TO b]"
    ];

    private static readonly string[] s_modifiers = ["", "", "", "", "~2", "^2", "~2^3", "~", "^\"3\""];
    private static readonly string[] s_prefixes = ["", "", "", "", "-", "+", "!", "NOT ", "NOT -", "NOT  +"];
    private static readonly string[] s_separators = [" ", " ", " OR ", " AND ", " || ", " && ", "  ", "\r\n", " AND  ", "", "\n", "\tOR\t"];
    private static readonly string[] s_colons = [":", ":", ":", " : ", ": "];

    private static readonly string[] s_fragments =
    [
        "a", "x.y", "1", "1.5", "now-1d/d", "*", "a*", "\\:", "\\", "\\\"", "é", "_exists_", "_missing_", "@include", "NOT", "NOT ", "OR", "AND",
        "||", "&&", "TO", "..", ".", ":", ":", "(", "(", ")", ")", "[", "]", "{", "}", "\"", "\"q r\"", "/", "/re.x/", "^", "^2", "~", "~3", "+",
        "-", "!", ">", "<", ">=", "<=", " ", " ", " ", " ", "\t", "\r\n", "a:b", "-a:b", "a:(b c)", "a:[1 TO 5]", "a:{1..5]", "a:>=5", "_exists_:a",
        "\"a b\"~2^3", " OR ", " AND ", " (a OR b) ", "NOT (a AND b)^2 ", "a : b ", "\n", "\r", "\f", "\u2028", "\u00A0", "or", "not ", "&", "|",
        "=", "\\ ", "\\\\", "*:*", "..."
    ];

    private readonly Random _random;
    private int _count;
    private int _groupsLeft;

    public QueryGenerator(int seed)
    {
        _random = new Random(seed);
    }

    /// <summary>Queries around the corners of the syntax, where a parser is most likely to differ from the grammar.</summary>
    public static IReadOnlyList<string> EdgeCases { get; } =
    [
        "", "  \t\r\n ", "value", " field:value ", "a b OR c AND d || e && f", "a OR(b) ORc AND", "(a)", "((a OR b) c)^2 -(d)",
        "NOT (a b) !c +d -e NOT f NOTg", "NOT -field:(a OR b)^\"3\"", "field : value other:\"quoted \\\" text\"~2^3 /re\\/gex/~^1.5",
        "_exists_:a NOT _missing_ : b -_exists_:c _exists_foo:d _exists_:\"e\"", "a:[1 TO 5] b:{1..5} c:[* TO \"x y\"}^2 -[1 TO 2] [1 .. 2]~3",
        "a:>5 b:>=5 c:< 5 d:<=\"5\"^2 -e:>1.5 >now-1d/d", "a\\:b:c\\ d x\\y z\\", "terms:(field~10 @include:active min:other)",
        ">5:[1 TO 2] >5.:3 >:5", "- a +-b -NOT", "OR a", "a OR", "a OR AND b", "NOT NOT a", "a:-b", "a:NOT b", "(a", "a)", "()", "\"a", "/a", "a:",
        "a:[1 TO", "a^", "NOT", "NOT ", "+", "+ ", "NOT NOT -a", "+NOT a", "NOT NOT a:b", "NOT NOT _exists_:a", "a:(", "a:()", "a:(b", "[1 TO 2",
        "[1", "a:[1 TO \"b", "\"", "/", "//", "a //", "_exists_:(a)", "_exists_:", "_exists_ a", "-_exists_:-a", "a\r\nb )", "a\r\n\r\n(b", ">", ">=",
        "a:>", "a:> ", ">5:x", ">5:(x)", "<a:b", ">=a:[1 TO 2]", "NOT >5:x", "-<5:x", " OR", "OR ", " OR OR ", "OR OR a", "a OR OR b", "(OR a)",
        "(a OR)", "(a OR )", "( )", "( OR )", "NOT OR a", "- OR a", "a AND NOT", "a:NOT", "a:NOT\t", "a:!", "a:+", "a: -b", "a:\"b", "a:/b", "*:*",
        "a:*", "a~ b", "a~2 b^", "a^\"b", "(a)^", "(a)~2", "a:(b)~2", "\\", "a\\", "\\a", "[* TO *]", "[.. TO 1]", "[1..2]", "[1...2]", "[1. TO 2]",
        "[1.5..2.5]", "[ 1 TO 2 ]", "[1 TO2]", "[1TO 2]", "[1  TO  2]", "{1 TO 2]", "[\"a\" TO \"b\"]", "[\"a\"..\"b\"]", "a\nb\rc\n\rd\u2028e (",
        "a\fb", "a AND\nb", "a &&b", "a || b && c", "a:b:c", "a::b", ":a", "a: b", "a :b", "+a:(+b -c)", "!(a)", "NOT(a)", "a^2^3", "a~2~3",
        "\"a\"\"b\"", "/a//b/", "a:/b/^2", "[a TO b]^2~3", "a:>\"b c\"~2", "_missing_:a^2", "_exists_:a~2", "_exists_", "_missing_:", "a\\", "a\\ ",
        "status:active", "type:error (status:open OR status:regressed) date:[now-7d TO now] -tag:ignored",
        "title:\"quick brown fox\"~2^3 price:[10 TO 500} -category:/ab.*c/ +_exists_:created NOT _missing_:deleted date:>=2024-01-01"
    ];

    /// <summary>Takes turns: a query that is usually valid, random pieces of syntax, and a usually valid query with a character or two changed.</summary>
    public string Next()
    {
        return (_count++ % 3) switch
        {
            0 => NextUsuallyValid(),
            1 => NextFragments(),
            _ => NextMutated()
        };
    }

    public string NextUsuallyValid()
    {
        var builder = new StringBuilder();
        _groupsLeft = MaxGroups;
        AppendClauses(builder, depth: 0);

        return builder.ToString();
    }

    public string NextFragments()
    {
        var builder = new StringBuilder();
        for (int count = _random.Next(1, MaxFragments + 1); count > 0; count--)
            builder.Append(Pick(s_fragments));

        return builder.ToString();
    }

    public string NextMutated()
    {
        var builder = new StringBuilder(NextUsuallyValid());
        for (int count = _random.Next(1, 3); count > 0 && builder.Length > 0; count--)
        {
            int index = _random.Next(builder.Length);
            if (_random.Next(2) is 0)
                builder.Remove(index, 1);
            else
                builder.Insert(index, MutationCharacters[_random.Next(MutationCharacters.Length)]);
        }

        return builder.ToString();
    }

    private void AppendClauses(StringBuilder builder, int depth)
    {
        int clauseCount = _random.Next(1, MaxClausesPerGroup + 1);
        for (int index = 0; index < clauseCount; index++)
        {
            if (index > 0)
                builder.Append(Pick(s_separators));

            builder.Append(Pick(s_prefixes));
            int kind = _random.Next(12);
            if (kind < 2 && depth < MaxGroupDepth && _groupsLeft > 0)
                AppendGroup(builder, depth);
            else if (kind is 2)
                builder.Append(_random.Next(2) is 0 ? "_exists_" : "_missing_").Append(Pick(s_colons)).Append(Pick(s_fields));
            else
                AppendTerm(builder);
        }
    }

    private void AppendGroup(StringBuilder builder, int depth)
    {
        _groupsLeft--;
        if (_random.Next(2) is 0)
            builder.Append(Pick(s_fields)).Append(Pick(s_colons));

        builder.Append('(');
        if (_random.Next(6) is 0)
            builder.Append(' ');

        AppendClauses(builder, depth + 1);
        builder.Append(')');
        if (_random.Next(5) is 0)
            builder.Append("^2");
    }

    private void AppendTerm(StringBuilder builder)
    {
        if (_random.Next(3) > 0)
            builder.Append(Pick(s_fields)).Append(Pick(s_colons));

        builder.Append(Pick(s_values)).Append(Pick(s_modifiers));
    }

    private string Pick(string[] choices)
    {
        return choices[_random.Next(choices.Length)];
    }
}
