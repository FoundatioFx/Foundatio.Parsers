using System;
using System.Collections;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Foundatio.Xunit;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Foundatio.Parsers.LuceneQueries.Tests;

/// <summary>
/// <c>Parse(query)</c> always runs the generated grammar, while <c>ParseAsync(query)</c> tries the faster reader first.
/// Both have to return the same tree and the same errors.
/// </summary>
[Trait("TestType", "Unit")]
public class LuceneQueryReaderTests : TestWithLoggingBase
{
    private const string TypicalQuery = "type:error (status:open OR status:regressed) date:[now-7d TO now] -tag:ignored";

    public LuceneQueryReaderTests(ITestOutputHelper output) : base(output) { }

    [Theory]
    [InlineData("")]
    [InlineData("  \t\r\n ")]
    [InlineData("value")]
    [InlineData(" field:value ")]
    [InlineData("a b OR c AND d || e && f")]
    [InlineData("a OR(b) ORc AND")]
    [InlineData("(a)")]
    [InlineData("((a OR b) c)^2 -(d)")]
    [InlineData("NOT (a b) !c +d -e NOT f NOTg")]
    [InlineData("NOT -field:(a OR b)^\"3\"")]
    [InlineData("field : value other:\"quoted \\\" text\"~2^3 /re\\/gex/~^1.5")]
    [InlineData("_exists_:a NOT _missing_ : b -_exists_:c _exists_foo:d _exists_:\"e\"")]
    [InlineData("a:[1 TO 5] b:{1..5} c:[* TO \"x y\"}^2 -[1 TO 2] [1 .. 2]~3")]
    [InlineData("a:>5 b:>=5 c:< 5 d:<=\"5\"^2 -e:>1.5 >now-1d/d")]
    [InlineData("a\\:b:c\\ d x\\y z\\")]
    [InlineData("terms:(field~10 @include:active min:other)")]
    [InlineData(">5:[1 TO 2] >5.:3 >:5")]
    [InlineData("- a +-b -NOT")]
    [InlineData("OR a")]
    [InlineData("a OR")]
    [InlineData("a OR AND b")]
    [InlineData("NOT NOT a")]
    [InlineData("a:-b")]
    [InlineData("a:NOT b")]
    [InlineData("(a")]
    [InlineData("a)")]
    [InlineData("()")]
    [InlineData("\"a")]
    [InlineData("/a")]
    [InlineData("a:")]
    [InlineData("a:[1 TO")]
    [InlineData("a^")]
    public async Task ParseAsync_WithSupportedSyntax_MatchesGrammar(string query)
    {
        // Arrange
        var parser = new LuceneQueryParser();

        // Act
        string actual = await DescribeAsync(() => parser.ParseAsync(query));

        // Assert
        Assert.Equal(await DescribeAsync(() => Task.FromResult<IQueryNode?>(parser.Parse(query))), actual);
    }

    [Fact]
    public async Task ParseAsync_WithRandomQueries_MatchesGrammar()
    {
        // Arrange
        string[] parts =
        [
            "a", "x.y", "1", "1.5", "now-1d/d", "*", "a*", "\\:", "\\", "\\\"", "é", "_exists_", "_missing_", "@include", "NOT", "NOT ", "OR", "AND",
            "||", "&&", "TO", "..", ".", ":", ":", "(", "(", ")", ")", "[", "]", "{", "}", "\"", "\"q r\"", "/", "/re.x/", "^", "^2", "~", "~3", "+",
            "-", "!", ">", "<", ">=", "<=", " ", " ", " ", " ", "\t", "\r\n", "a:b", "-a:b", "a:(b c)", "a:[1 TO 5]", "a:{1..5]", "a:>=5", "_exists_:a",
            "\"a b\"~2^3", " OR ", " AND ", " (a OR b) ", "NOT (a AND b)^2 ", "a : b "
        ];
        var random = new Random(12345);
        var parser = new LuceneQueryParser();

        for (int index = 0; index < 5000; index++)
        {
            string query = String.Concat(Enumerable.Range(0, random.Next(1, 12)).Select(_ => parts[random.Next(parts.Length)]));

            // Act
            string actual = await DescribeAsync(() => parser.ParseAsync(query));

            // Assert
            string expected = await DescribeAsync(() => Task.FromResult<IQueryNode?>(parser.Parse(query)));
            Assert.True(expected == actual, $"Query: {query}\nGrammar: {expected}\nActual: {actual}");
        }
    }

    [Fact]
    public async Task ParseAsync_WithTracer_TracesGrammarRules()
    {
        // Arrange
        Log.DefaultLogLevel = LogLevel.Trace;
        var parser = new LuceneQueryParser { Tracer = new LoggingTracer(_logger) };

        // Act
        await parser.ParseAsync("field:value");

        // Assert
        Assert.Contains(Log.LogEntries, entry => entry.Message.Contains("field_exp"));
    }

    [Fact]
    public Task ParseAsync_WithNullQuery_ThrowsArgumentNullException()
    {
        return Assert.ThrowsAsync<ArgumentNullException>(() => new LuceneQueryParser().ParseAsync(null!));
    }

    [Theory]
    [InlineData("status:active", 1)]
    [InlineData(TypicalQuery, 4)]
    [InlineData("title:\"quick brown fox\"~2^3 price:[10 TO 500} -category:/ab.*c/ +_exists_:created NOT _missing_:deleted date:>=2024-01-01", 5)]
    public async Task ParseAsync_WithOrdinaryQuery_AllocatesLittleMoreThanTheTree(string query, int maxKilobytes)
    {
        // Arrange
        var parser = new LuceneQueryParser();
        await parser.ParseAsync(query);

        // Act
        long before = GC.GetAllocatedBytesForCurrentThread();
        _ = parser.ParseAsync(query);
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        // Assert
        Assert.InRange(allocated, 1, maxKilobytes * 1024);
    }

    private static async Task<string> DescribeAsync(Func<Task<IQueryNode?>> parse)
    {
        var builder = new StringBuilder();
        try
        {
            Describe(builder, await parse(), null);
        }
        catch (FormatException ex)
        {
            builder.Append($"{ex.Message} at {ex.Data["cursor"]}");
        }

        return builder.ToString();
    }

    private static void Describe(StringBuilder builder, IQueryNode? node, IQueryNode? parent)
    {
        if (node is null)
            return;

        Assert.Same(parent, node.Parent);
        builder.Append(node.GetType().Name).Append('{');
        foreach (var property in node.GetType().GetProperties().OrderBy(property => property.Name, StringComparer.Ordinal))
        {
            object? value = property.GetValue(node);
            if (value is null || value is ICollection { Count: 0 } || property.Name is "Parent" or "Children" or "Left" or "Right")
                continue;

            builder.Append(property.Name).Append('=').Append(value).Append(';');
        }

        if (node is GroupNode group)
        {
            Describe(builder.Append(" L:"), group.Left, group);
            Describe(builder.Append(" R:"), group.Right, group);
        }

        builder.Append('}');
    }
}
