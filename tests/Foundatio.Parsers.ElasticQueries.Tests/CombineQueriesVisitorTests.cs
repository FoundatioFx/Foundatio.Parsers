using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch.QueryDsl;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Parsers.ElasticQueries.Visitors;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Foundatio.Parsers.LuceneQueries.Visitors;
using Foundatio.Xunit;
using Xunit;

namespace Foundatio.Parsers.ElasticQueries.Tests;

public class CombineQueriesVisitorTests : TestWithLoggingBase
{
    public CombineQueriesVisitorTests(ITestOutputHelper output) : base(output) { }

    [Theory]
    [InlineData(" OR ")]
    [InlineData(" AND ")]
    public async Task BuildQueryAsync_WithLongClauseList_AllocatesInProportionToClauseCount(string separator)
    {
        // Arrange
        var parser = CreateParser();
        await MeasureAllocationsAsync(parser, CreateQuery(100, separator));

        // Act
        long small = await MeasureAllocationsAsync(parser, CreateQuery(1000, separator));
        long large = await MeasureAllocationsAsync(parser, CreateQuery(4000, separator));

        // Assert
        Assert.InRange(large / (double)small, 3.5, 4.5);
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

    [Fact]
    public async Task BuildQueryAsync_WithQueryFromCustomVisitor_DoesNotModifyIt()
    {
        // Arrange
        var shared = new BoolQuery { Should = [new TermQuery("f", "x"), new TermQuery("f", "y")] };
        var parser = new ElasticQueryParser(configuration => configuration
            .SetLoggerFactory(Log)
            .AddQueryVisitor(new SharedQueryVisitor(shared), 100));

        // Act
        await parser.BuildQueryAsync("f:a OR f:b OR f:shared");
        await parser.BuildQueryAsync("f:a OR f:b OR f:c OR f:shared");

        // Assert
        Assert.Equal(2, shared.Should.Count);
    }

    private ElasticQueryParser CreateParser() => new(configuration => configuration.SetLoggerFactory(Log));

    private static string CreateQuery(int count, string separator)
    {
        return String.Join(separator, Enumerable.Range(0, count).Select(index => $"f:v{index}"));
    }

    private static Task<long> MeasureAllocationsAsync(ElasticQueryParser parser, string query)
    {
        var completion = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        var thread = new Thread(() =>
        {
            try
            {
                long before = GC.GetAllocatedBytesForCurrentThread();
                parser.BuildQueryAsync(query).GetAwaiter().GetResult();
                completion.SetResult(GC.GetAllocatedBytesForCurrentThread() - before);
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
