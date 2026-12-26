using System.Collections.Generic;
using System.Linq;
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
    [InlineData("f:a OR +(f:x OR f:y) OR (f:b AND f:c)", GroupOperator.And)]
    [InlineData("f:a OR +f:(x OR y) OR (f:b AND f:c)", GroupOperator.And)]
    [InlineData("f:a OR +(f:x OR f:y) OR NOT f:b", GroupOperator.And)]
    [InlineData("f:a OR (f:b AND f:c) OR +(f:x OR f:y)", GroupOperator.And)]
    [InlineData("f:a +(f:x OR f:y) -f:b", GroupOperator.Or)]
    public async Task BuildQueryAsync_WithRequiredGroupBesideClauseThatIsNotMerged_KeepsGroupClausesUnchanged(string query, GroupOperator defaultOperator)
    {
        // Arrange
        var parser = CreateParser();
        var context = new ElasticQueryVisitorContext { UseScoring = true, DefaultOperator = defaultOperator };

        // Act
        var result = await parser.BuildQueryAsync(query, context);

        // Assert
        var group = Assert.Single(result.Bool!.Must!);
        Assert.Equal(["x", "y"], group.Bool!.Should!.Select(clause => clause.Term?.Value.ToString()));
    }

    [Theory]
    [InlineData("f:shared OR (f:b AND f:c)")]
    [InlineData("(f:b AND f:c) OR f:shared")]
    [InlineData("f:shared OR NOT f:b")]
    public async Task BuildQueryAsync_WithQueryFromCustomVisitorBesideClauseThatIsNotMerged_DoesNotModifyIt(string query)
    {
        // Arrange
        Query shared = new BoolQuery { Should = new List<Query> { new TermQuery("f", "x"), new TermQuery("f", "y") } };
        var parser = new ElasticQueryParser(configuration => configuration
            .SetLoggerFactory(Log)
            .AddQueryVisitor(new SharedQueryVisitor(shared), 100));

        // Act
        await parser.BuildQueryAsync(query, new ElasticQueryVisitorContext { UseScoring = true });
        await parser.BuildQueryAsync(query);

        // Assert
        Assert.Equal(["f:x", "f:y"], GetTerms(shared));
    }

    [Theory]
    [InlineData("f:1 OR NOT f:2 OR f:3 OR NOT f:4", new[] { "f:1", "f:3", "NOT f:4", "NOT f:2" })]
    [InlineData("f:1 OR (f:2 OR f:3) OR f:4", new[] { "f:1", "f:2", "f:3", "f:4" })]
    [InlineData("(f:1 OR f:2) OR NOT f:3 OR f:4 OR (f:5 OR f:6)", new[] { "f:1", "f:2", "f:4", "f:5", "f:6", "NOT f:3" })]
    public async Task BuildQueryAsync_WithMixedClauses_KeepsClauseOrder(string query, string[] expected)
    {
        // Arrange
        var parser = CreateParser();

        // Act
        var result = await parser.BuildQueryAsync(query);

        // Assert
        Assert.Equal(expected, GetTerms(result));
    }

    private ElasticQueryParser CreateParser() => new(configuration => configuration.SetLoggerFactory(Log));

    private static IEnumerable<string> GetTerms(Query query)
    {
        if (query.Term is { } term)
            return [$"{term.Field}:{term.Value}"];

        return query.Bool!.MustNot is { } excluded
            ? excluded.SelectMany(GetTerms).Select(clause => $"NOT {clause}")
            : (query.Bool.Should ?? query.Bool.Filter ?? query.Bool.Must)!.SelectMany(GetTerms);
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
