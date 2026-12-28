using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch.QueryDsl;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Parsers.ElasticQueries.Visitors;
using Foundatio.Parsers.LuceneQueries.Extensions;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Foundatio.Parsers.LuceneQueries.Visitors;
using Foundatio.Xunit;
using Xunit;

namespace Foundatio.Parsers.ElasticQueries.Tests;

public class CombineQueriesVisitorTests : TestWithLoggingBase
{
    public CombineQueriesVisitorTests(ITestOutputHelper output) : base(output) { }

    [Theory]
    [InlineData(" OR ", "f:v", "f:v")]
    [InlineData(" OR ", "f:v", "NOT f:v")]
    [InlineData(" OR ", "f:v", "(f:v AND f:w)")]
    [InlineData(" OR ", "f:v", "(f:v OR f:w)")]
    [InlineData(" OR ", "f:v", "(f:v OR f:w)^2")]
    [InlineData(" AND ", "f:v", "f:v")]
    [InlineData(" AND ", "f:v", "NOT f:v")]
    [InlineData(" AND ", "f:v", "(f:v AND f:w)")]
    [InlineData(" AND ", "f:v", "(f:v OR f:w)")]
    [InlineData(" ", "+f:v", "-f:v")]
    public async Task BuildQueryAsync_WithLongClauseList_AllocatesInProportionToClauseCount(string separator, string evenClause, string oddClause)
    {
        // Arrange
        var parser = CreateParser();
        await MeasureAsync(parser, CreateQuery(100));

        // Act
        var small = await MeasureAsync(parser, CreateQuery(1000));
        var large = await MeasureAsync(parser, CreateQuery(4000));

        // Assert
        Assert.InRange(large.Allocated / (double)small.Allocated, 3.5, 4.5);

        string CreateQuery(int count) => String.Join(separator, Enumerable.Range(0, count).Select(index => index % 2 is 0 ? evenClause : oddClause));
    }

    [Theory]
    [InlineData("f:1 OR NOT f:2 OR f:3 OR NOT f:4", new[] { "f:1", "f:3", "NOT f:4", "NOT f:2" })]
    [InlineData("f:1 OR (f:2 OR f:3) OR f:4", new[] { "f:1", "f:2", "f:3", "f:4" })]
    [InlineData("(f:1 OR f:2) OR NOT f:3 OR f:4 OR (f:5 OR f:6)", new[] { "f:1", "f:2", "f:4", "f:5", "f:6", "NOT f:3" })]
    [InlineData("f:1 AND NOT f:2 AND f:3 AND NOT f:4", new[] { "f:1", "NOT f:2", "f:3", "NOT f:4" })]
    [InlineData("f:1 AND (f:2 AND f:3) AND f:4", new[] { "f:1", "f:2", "f:3", "f:4" })]
    public async Task BuildQueryAsync_WithMixedClauses_KeepsClauseOrder(string query, string[] expected)
    {
        // Arrange
        var parser = CreateParser();

        // Act
        var result = await parser.BuildQueryAsync(query);

        // Assert
        Assert.Equal(expected, GetTerms(result));
    }

    [Fact]
    public async Task BuildQueryAsync_WithFieldOnLongList_TakesAboutAsLongAsFieldOnEveryClause()
    {
        // Arrange
        const int clauseCount = 6000;
        var parser = CreateParser();
        string fieldOnList = $"f:({String.Join(" OR ", Enumerable.Range(0, clauseCount).Select(index => $"v{index}"))})";
        string fieldOnClauses = $"({String.Join(" OR ", Enumerable.Range(0, clauseCount).Select(index => $"f:v{index}"))})";
        var fastestOnList = TimeSpan.MaxValue;
        var fastestOnClauses = TimeSpan.MaxValue;

        // Act
        for (int run = 0; run < 5; run++)
        {
            var onList = await MeasureAsync(parser, fieldOnList);
            var onClauses = await MeasureAsync(parser, fieldOnClauses);
            fastestOnList = onList.Elapsed < fastestOnList ? onList.Elapsed : fastestOnList;
            fastestOnClauses = onClauses.Elapsed < fastestOnClauses ? onClauses.Elapsed : fastestOnClauses;
        }

        // Assert: only clauses without a field need the field of the list, and must not search the whole list for it. Both
        // lists have the same length because garbage collection takes longer per clause in a longer list.
        Assert.InRange(fastestOnList / fastestOnClauses, 0, 3);
    }

    [Fact]
    public async Task BuildQueryAsync_WithNestedScopes_UsesFieldOfClosestGroup()
    {
        // Arrange
        var parser = new ElasticQueryParser(configuration => configuration.SetLoggerFactory(Log).SetDefaultFields(["d"]));
        var context = new ElasticQueryVisitorContext { UseScoring = true };

        // Act
        var query = await parser.BuildQueryAsync("1 OR a:(2 OR (3 OR 4) OR b:(5 OR 6) OR 7) OR 8", context);

        // Assert
        Assert.Equal(["d:1", "a:2", "d:3", "d:4", "b:5", "b:6", "a:7", "d:8"], GetTerms(query));
        Assert.Equal(["a", "b", "d"], context.GetValidationResult().ReferencedFields.Order());
    }

    [Theory]
    [InlineData(" OR ")]
    [InlineData(" AND ")]
    public async Task BuildQueryAsync_WithClauseList_KeepsClausesInOrder(string separator)
    {
        // Arrange
        var parser = CreateParser();

        // Act
        var query = await parser.BuildQueryAsync(CreateQuery(20, separator));

        // Assert
        var clauses = separator is " AND " ? query.Bool!.Filter! : query.Bool!.Filter!.Single().Bool!.Should!;
        Assert.Equal(Enumerable.Range(0, 20).Select(index => $"v{index}"), clauses.Select(clause => clause.Term!.Value.ToString()));
    }

    [Fact]
    public async Task BuildQueryAsync_WithRequiredClauseBeforeGroup_KeepsGroupClausesUnchanged()
    {
        // Arrange
        var parser = CreateParser();

        // Act
        var query = await parser.BuildQueryAsync("f:a OR +f:b OR f:c OR (f:x OR f:y OR f:z)", new ElasticQueryVisitorContext { UseScoring = true });

        // Assert
        Assert.Equal("b", Assert.Single(query.Bool!.Must!).Term!.Value.ToString());
        var group = Assert.Single(query.Bool.Should!, clause => clause.Bool is not null);
        Assert.Equal(["x", "y", "z"], group.Bool!.Should!.Select(clause => clause.Term!.Value.ToString()));
    }

    [Theory]
    [InlineData("f:a OR f:c OR >5 OR +(f:x OR f:y OR f:z)")]
    [InlineData("f:a OR f:c OR removed:1 OR +(f:x OR f:y OR f:z)")]
    public async Task BuildQueryAsync_WithClauseWithoutQueryBeforeRequiredGroup_KeepsGroupClausesUnchanged(string query)
    {
        // Arrange
        var parser = new ElasticQueryParser(configuration => configuration
            .SetLoggerFactory(Log)
            .AddQueryVisitor(new RemoveFieldsQueryVisitor(["removed"]), 100));

        // Act
        var result = await parser.BuildQueryAsync(query, new ElasticQueryVisitorContext { UseScoring = true });

        // Assert
        var group = Assert.Single(result.Bool!.Must!, clause => clause.Bool is not null);
        Assert.Equal(["f:x", "f:y", "f:z"], GetTerms(group));
    }

    [Theory]
    [InlineData("f:a OR f:b OR f:c OR f:d", true)]
    [InlineData("f:a AND f:b AND f:c AND f:d", false)]
    public async Task ParseAsync_WithClauseList_KeepsQueryOfEveryGroup(string query, bool useScoring)
    {
        // Arrange
        var parser = CreateParser();

        // Act
        var root = (GroupNode)(await parser.ParseAsync(query, new ElasticQueryVisitorContext { UseScoring = useScoring }))!;

        // Assert
        var rest = (GroupNode)root.Right!;
        Assert.Equal(["f:c", "f:d"], GetTerms((await rest.Right!.GetQueryAsync())!));
        Assert.Equal(["f:b", "f:c", "f:d"], GetTerms((await rest.GetQueryAsync())!));
        Assert.Equal(["f:a", "f:b", "f:c", "f:d"], GetTerms((await root.GetQueryAsync())!));
    }

    [Theory]
    [InlineData("f:a OR f:b OR f:shared")]
    [InlineData("f:a OR f:b OR f:c OR f:shared")]
    [InlineData("f:a OR f:b OR f:shared OR >5")]
    public async Task BuildQueryAsync_WithQueryFromCustomVisitor_DoesNotModifyIt(string query)
    {
        // Arrange
        var context = new ElasticQueryVisitorContext { UseScoring = true };
        var shared = await CreateParser().BuildQueryAsync("f:x OR f:y OR f:z", context);
        var parser = new ElasticQueryParser(configuration => configuration
            .SetLoggerFactory(Log)
            .AddQueryVisitor(new SharedQueryVisitor(shared), 100));

        // Act
        await parser.BuildQueryAsync(query, new ElasticQueryVisitorContext { UseScoring = true });
        await parser.BuildQueryAsync(query);

        // Assert
        Assert.Equal(["f:x", "f:y", "f:z"], GetTerms(shared));
    }

    [Fact]
    public async Task BuildQueryAsync_WhenClausesAreChangedAfterwards_KeepsOtherGroupsUnchanged()
    {
        // Arrange
        var parser = CreateParser();
        var root = (GroupNode)(await parser.ParseAsync("f:a OR f:b OR f:c OR f:d", new ElasticQueryVisitorContext { UseScoring = true }))!;
        var query = (await root.GetQueryAsync())!;
        var rest = (await root.Right!.GetQueryAsync())!;

        // Act
        rest.Bool!.Should!.Add(new TermQuery("f", "e"));
        query.Bool!.Should!.Remove(query.Bool.Should.First());

        // Assert
        Assert.Equal(["f:b", "f:c", "f:d", "f:e"], GetTerms(rest));
        Assert.Equal(["f:b", "f:c", "f:d"], GetTerms(query));
        Assert.Equal(3, query.Bool.Should.Count);
    }

    private ElasticQueryParser CreateParser() => new(configuration => configuration.SetLoggerFactory(Log));

    private static string CreateQuery(int count, string separator)
    {
        return String.Join(separator, Enumerable.Range(0, count).Select(index => $"f:v{index}"));
    }

    private static IEnumerable<string> GetTerms(Query query)
    {
        if (query.Term is { } term)
            return [$"{term.Field}:{term.Value}"];

        return query.Bool!.MustNot is { } excluded
            ? excluded.SelectMany(GetTerms).Select(clause => $"NOT {clause}")
            : (query.Bool.Should ?? query.Bool.Filter)!.SelectMany(GetTerms);
    }

    private static Task<(long Allocated, TimeSpan Elapsed)> MeasureAsync(ElasticQueryParser parser, string query)
    {
        var completion = new TaskCompletionSource<(long, TimeSpan)>(TaskCreationOptions.RunContinuationsAsynchronously);
        var thread = new Thread(() =>
        {
            try
            {
                long before = GC.GetAllocatedBytesForCurrentThread();
                long started = Stopwatch.GetTimestamp();
                parser.BuildQueryAsync(query).GetAwaiter().GetResult();
                completion.SetResult((GC.GetAllocatedBytesForCurrentThread() - before, Stopwatch.GetElapsedTime(started)));
            }
            catch (Exception ex)
            {
                completion.SetException(ex);
            }
        }, 256 * 1024 * 1024);
        thread.Start();

        return completion.Task;
    }

    private sealed class SharedQueryVisitor(Query query) : ChainableQueryVisitor
    {
        public override void Visit(TermNode node, IQueryVisitorContext context)
        {
            if (node.Term is "shared")
                node.SetQuery(query);
        }
    }
}
