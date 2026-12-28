using System;
using System.Linq;
using System.Threading.Tasks;
using Foundatio.Parsers.ElasticQueries.Visitors;
using Foundatio.Parsers.LuceneQueries;
using Foundatio.Parsers.LuceneQueries.Extensions;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Foundatio.Parsers.LuceneQueries.Visitors;
using Foundatio.Parsers.Tests;
using Foundatio.Xunit;
using Xunit;

namespace Foundatio.Parsers.ElasticQueries.Tests;

[Trait("TestType", "Unit")]
public class DeepQueryTests : TestWithLoggingBase
{
    private const int ClauseCount = 2000;

    public DeepQueryTests(ITestOutputHelper output) : base(output) { }

    [Fact]
    public Task BuildQueryAsync_WithLongOrList_ReturnsEveryClause()
    {
        return SmallStack.RunAsync(async () =>
        {
            // Arrange
            string query = $"tag:({String.Join(" OR ", Enumerable.Range(0, ClauseCount).Select(i => $"v{i}"))})";

            // Act
            var result = await CreateParser().BuildQueryAsync(query);

            // Assert
            Assert.Equal(ClauseCount, FindShouldCount(result));
        });
    }

    [Theory]
    [InlineData(" AND ", " OR ", "")]
    [InlineData(" AND ", " AND ", "+")]
    public Task BuildQueryAsync_WithDeepTree_ReturnsQuery(string evenSeparator, string oddSeparator, string lastPrefix)
    {
        return SmallStack.RunAsync(async () =>
        {
            // Arrange
            string clauses = String.Concat(Enumerable.Range(0, ClauseCount).Select(i => $"f{i}:v{i}" + (i % 2 == 0 ? evenSeparator : oddSeparator)));

            // Act
            var result = await CreateParser().BuildQueryAsync($"first:1 OR {clauses}{lastPrefix}last:1");

            // Assert
            Assert.NotNull(result.Bool);
        });
    }

    [Fact]
    public Task BuildQueryAsync_WithNestedParentheses_BuildsOrThrowsValidationException()
    {
        return SmallStack.RunAsync(async () =>
        {
            // Arrange
            string supported = new string('(', 200) + "a:1" + new string(')', 200);
            string tooDeep = new string('(', 100_000) + "a:1" + new string(')', 100_000);

            // Act
            var result = await CreateParser().BuildQueryAsync(supported);
            var exception = await Assert.ThrowsAsync<QueryValidationException>(() => CreateParser().BuildQueryAsync(tooDeep));

            // Assert
            Assert.NotNull(result);
            Assert.Contains("nested too deeply", exception.Message);
        });
    }

    [Fact]
    public Task BuildAggregationsAsync_WithLongList_KeepsOrder()
    {
        return SmallStack.RunAsync(async () =>
        {
            // Arrange
            const int aggregationCount = 5000;
            string aggregations = String.Join(" ", Enumerable.Range(0, aggregationCount).Select(i => $"min:f{i}"));

            // Act
            var result = await CreateParser().BuildAggregationsAsync(aggregations);

            // Assert
            Assert.NotNull(result);
            var names = result.Aggregations.Select(a => a.Name).ToArray();
            Assert.Equal(aggregationCount, names.Length);
            Assert.Equal([$"min_f{aggregationCount - 2}", $"min_f{aggregationCount - 1}", $"min_f{aggregationCount - 3}"], names.Take(3));
            Assert.Equal("min_f0", names[^1]);
        });
    }

    [Fact]
    public Task BuildSortAsync_WithLongList_KeepsOrder()
    {
        return SmallStack.RunAsync(async () =>
        {
            // Arrange
            string sort = String.Join(" ", Enumerable.Range(0, ClauseCount).Select(i => $"-f{i}"));

            // Act
            var result = await CreateParser().BuildSortAsync(sort);

            // Assert
            Assert.Equal(Enumerable.Range(0, ClauseCount).Select(i => $"f{i}"), result.Select(s => s.Field!.Field.Name));
        });
    }

    [Theory]
    [InlineData(QueryTypes.Query, "a b", true)]
    [InlineData(QueryTypes.Query, "a b c", false)]
    [InlineData(QueryTypes.Query, "a @include:two", false)]
    [InlineData(QueryTypes.Aggregation, "terms:(a min:b)", true)]
    [InlineData(QueryTypes.Aggregation, "terms:(a min:b max:c)", false)]
    [InlineData(QueryTypes.Sort, "-a b", true)]
    [InlineData(QueryTypes.Sort, "-a b c", false)]
    public async Task ParseAsync_WithAllowedMaxClauseCount_StopsLaterVisitors(string queryType, string query, bool isValid)
    {
        // Arrange
        var laterVisitor = new CountingVisitor();
        var parser = new ElasticQueryParser(c => c
            .SetLoggerFactory(Log)
            .SetValidationOptions(new QueryValidationOptions { AllowedMaxClauseCount = 2 })
            .UseIncludes(_ => "x OR y")
            .AddVisitor(laterVisitor, 31));
        var context = new ElasticQueryVisitorContext { QueryType = queryType };

        // Act
        var result = await parser.ParseAsync(query, context);

        // Assert
        Assert.Equal(isValid, result is not null);
        Assert.Equal(isValid ? 1 : 0, laterVisitor.CallCount);
        Assert.Equal(isValid ? "" : "Query has a clause count greater than the allowed maximum 2.", context.GetValidationResult().Message);
    }

    private sealed class CountingVisitor : ChainableQueryVisitor
    {
        public int CallCount { get; private set; }

        public override Task<IQueryNode?> AcceptAsync(IQueryNode node, IQueryVisitorContext context)
        {
            CallCount++;
            return Task.FromResult<IQueryNode?>(node);
        }
    }

    private ElasticQueryParser CreateParser() => new(c => c.SetLoggerFactory(Log));

    private static int FindShouldCount(Elastic.Clients.Elasticsearch.QueryDsl.Query query)
    {
        while (query.Bool is { } boolQuery)
        {
            if (boolQuery.Should is { Count: > 0 } should)
                return should.Count;

            query = (boolQuery.Must ?? boolQuery.Filter)!.Single();
        }

        return 0;
    }
}
