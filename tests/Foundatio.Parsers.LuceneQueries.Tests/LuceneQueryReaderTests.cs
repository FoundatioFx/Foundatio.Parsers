using System;
using System.Linq;
using System.Runtime.ExceptionServices;
using System.Threading;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Foundatio.Xunit;
using Microsoft.Extensions.Logging;
using Pegasus.Common;
using Pegasus.Common.Tracing;
using Xunit;

namespace Foundatio.Parsers.LuceneQueries.Tests;

/// <summary>
/// What the hand-written parser does beyond matching the grammar it replaced, which <see cref="ParserReferenceTests"/> covers.
/// </summary>
[Trait("TestType", "Unit")]
public class LuceneQueryReaderTests : TestWithLoggingBase
{
    // Threads get 1 MB on Windows and 8 MB on Linux by default. A fixed size makes the stack run out at the same depth everywhere.
    private const int SmallStackSize = 1024 * 1024;
    private const int TooManyGroups = 100_000;

    public LuceneQueryReaderTests(ITestOutputHelper output) : base(output) { }

    [Theory]
    [InlineData("(")]
    [InlineData("field:(")]
    [InlineData("NOT (")]
    [InlineData("other OR (")]
    public void Parse_WithGroupsNestedTooDeeply_ThrowsFormatException(string groupStart)
    {
        // Arrange
        string query = String.Concat(Enumerable.Repeat(groupStart, TooManyGroups)) + "value" + new string(')', TooManyGroups);
        var parser = new LuceneQueryParser();

        // Act
        var ex = Assert.Throws<FormatException>(() => RunOnSmallStack(() => parser.Parse(query)));

        // Assert
        AssertNestedTooDeeply(ex, query);
    }

    [Fact]
    public void Parse_WithTooManyUnclosedGroups_ThrowsFormatException()
    {
        // Arrange
        string query = new string('(', TooManyGroups) + "value";
        var parser = new LuceneQueryParser();

        // Act
        var ex = Assert.Throws<FormatException>(() => RunOnSmallStack(() => parser.Parse(query)));

        // Assert
        AssertNestedTooDeeply(ex, query);
    }

    [Fact]
    public void ParseAsync_WithGroupsNestedTooDeeply_ThrowsFormatException()
    {
        // Arrange
        string query = new string('(', TooManyGroups) + "value" + new string(')', TooManyGroups);
        var parser = new LuceneQueryParser();

        // Act
        var ex = Assert.Throws<FormatException>(() => RunOnSmallStack(() => parser.ParseAsync(query).GetAwaiter().GetResult()));

        // Assert
        AssertNestedTooDeeply(ex, query);
    }

    [Fact]
    public void Parse_With300NestedGroups_ReturnsEveryGroup()
    {
        // Arrange
        const int groupCount = 300;
        string query = String.Concat(Enumerable.Repeat("field:(", groupCount)) + "value" + new string(')', groupCount);
        var parser = new LuceneQueryParser();

        // Act
        var result = RunOnSmallStack(() => parser.Parse(query));

        // Assert
        IQueryNode? node = result.Left;
        for (int depth = 0; depth < groupCount; depth++)
        {
            var group = Assert.IsType<GroupNode>(node);
            Assert.Equal("field", group.Field);
            node = group.Left;
        }

        Assert.Equal("value", Assert.IsType<TermNode>(node).Term);
    }

    [Fact]
    public void Parse_With50000Clauses_NeedsNoStackPerClause()
    {
        // Arrange
        const int clauseCount = 50_000;
        string query = String.Join(" OR ", Enumerable.Range(1, clauseCount).Select(id => $"id:{id}"));
        var parser = new LuceneQueryParser();

        // Act
        var result = RunOnSmallStack(() => parser.Parse(query));

        // Assert
        var group = result;
        for (int id = 1; id < clauseCount; id++)
        {
            Assert.Equal(GroupOperator.Or, group.Operator);
            Assert.Equal(id.ToString(), Assert.IsType<TermNode>(group.Left).Term);
            if (id < clauseCount - 1)
                group = Assert.IsType<GroupNode>(group.Right);
        }

        Assert.Equal(clauseCount.ToString(), Assert.IsType<TermNode>(group.Right).Term);
    }

    [Fact]
    public void Parse_WithTracer_ReportsNothingToTheTracer()
    {
        // Arrange
        Log.DefaultLogLevel = LogLevel.Trace;
        var tracer = new LoggingTracer(_logger);
        var parser = new LuceneQueryParser { Tracer = tracer };

        // Act
        var result = parser.Parse("field:value");

        // Assert
        Assert.Same(tracer, parser.Tracer);
        Assert.Equal("field:value", result.ToString());
        Assert.Empty(Log.LogEntries);
    }

    [Fact]
    public void Tracer_WhenSetToNull_IsTheNullTracer()
    {
        // Arrange
        var parser = new LuceneQueryParser { Tracer = new LoggingTracer(_logger) };

        // Act
        parser.Tracer = null;

        // Assert
        Assert.Same(NullTracer.Instance, parser.Tracer);
    }

    private static void AssertNestedTooDeeply(FormatException ex, string query)
    {
        Assert.Equal("Group expressions are nested too deeply", ex.Message);
        Assert.IsType<InsufficientExecutionStackException>(ex.InnerException);
        var cursor = Assert.IsType<Cursor>(ex.Data["cursor"]);
        Assert.Same(query, cursor.Subject);
        Assert.InRange(cursor.Location, 1, query.Length);
    }

    private static T RunOnSmallStack<T>(Func<T> function)
    {
        T result = default!;
        ExceptionDispatchInfo? failure = null;
        var thread = new Thread(() =>
        {
            try
            {
                result = function();
            }
            catch (Exception ex)
            {
                failure = ExceptionDispatchInfo.Capture(ex);
            }
        }, SmallStackSize);

        thread.Start();
        thread.Join();
        failure?.Throw();

        return result;
    }
}
