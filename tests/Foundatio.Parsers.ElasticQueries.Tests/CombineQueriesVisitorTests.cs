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
    [InlineData(" OR ")]
    [InlineData(" AND ")]
    public async Task BuildQueryAsync_WithLongClauseList_AllocatesInProportionToClauseCount(string separator)
    {
        // Arrange
        var parser = CreateParser();
        await MeasureAsync(parser, CreateQuery(100, separator));

        // Act
        var small = await MeasureAsync(parser, CreateQuery(1000, separator));
        var large = await MeasureAsync(parser, CreateQuery(4000, separator));

        // Assert
        Assert.InRange(large.Allocated / (double)small.Allocated, 3.5, 4.5);
    }

    [Fact]
    public async Task BuildQueryAsync_WithFieldOnGroup_IsAsFastAsFieldOnEveryTerm()
    {
        // Arrange
        var parser = CreateParser();
        string fieldOnTerms = CreateQuery(4000, " OR ");
        string fieldOnGroup = $"f:({fieldOnTerms.Replace("f:", String.Empty)})";
        var fastestOnTerms = TimeSpan.MaxValue;
        var fastestOnGroup = TimeSpan.MaxValue;

        // Act
        for (int run = 0; run < 8; run++)
        {
            var onTerms = await MeasureAsync(parser, fieldOnTerms);
            var onGroup = await MeasureAsync(parser, fieldOnGroup);
            fastestOnTerms = onTerms.Elapsed < fastestOnTerms ? onTerms.Elapsed : fastestOnTerms;
            fastestOnGroup = onGroup.Elapsed < fastestOnGroup ? onGroup.Elapsed : fastestOnGroup;
        }

        // Assert: this is about 1, or more than 3 when a visitor searches the whole list for the group again for every term.
        Assert.InRange(fastestOnGroup / fastestOnTerms, 0, 2);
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

    private static IEnumerable<string> GetTerms(Query query)
    {
        return query.Term is { } term ? [$"{term.Field}:{term.Value}"] : query.Bool!.Should!.SelectMany(GetTerms);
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
