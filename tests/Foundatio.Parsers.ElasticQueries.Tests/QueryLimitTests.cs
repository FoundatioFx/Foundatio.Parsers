using System;
using System.Linq;
using System.Threading.Tasks;
using Foundatio.Parsers.LuceneQueries;
using Foundatio.Xunit;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Foundatio.Parsers.ElasticQueries.Tests;

public class QueryLimitTests : TestWithLoggingBase
{
    public QueryLimitTests(ITestOutputHelper output) : base(output)
    {
        Log.DefaultLogLevel = LogLevel.Trace;
    }

    [Fact]
    public async Task BuildQueryAsync_WithClauseCountAtLimit_BuildsQuery()
    {
        // Arrange
        var parser = CreateParser(new QueryValidationOptions { AllowedMaxClauseCount = 250 });

        // Act
        var query = await parser.BuildQueryAsync(CreateOrQuery(250));

        // Assert
        Assert.NotNull(query);
    }

    [Theory]
    [InlineData(251)]
    [InlineData(2000)]
    public async Task BuildQueryAsync_WithClauseCountOverLimit_Throws(int termCount)
    {
        // Arrange
        var parser = CreateParser(new QueryValidationOptions { AllowedMaxClauseCount = 250 });

        // Act
        var ex = await Assert.ThrowsAsync<QueryValidationException>(() => parser.BuildQueryAsync(CreateOrQuery(termCount)));

        // Assert
        Assert.Contains($"clause count {termCount} greater than the allowed maximum 250", ex.Message);
    }

    [Fact]
    public async Task ValidateQueryAsync_WithClauseCountOverLimit_ReturnsInvalidResult()
    {
        // Arrange
        var parser = CreateParser(new QueryValidationOptions { AllowedMaxClauseCount = 250 });

        // Act
        var result = await parser.ValidateQueryAsync(CreateOrQuery(2000));

        // Assert
        Assert.False(result.IsValid);
        Assert.Equal(QueryTypes.Query, result.QueryType);
        Assert.Equal(2000, result.ClauseCount);
        Assert.Single(result.ValidationErrors);
    }

    [Fact]
    public async Task ValidateSortAsync_WithClauseCountOverLimit_SetsQueryType()
    {
        // Arrange
        var parser = CreateParser(new QueryValidationOptions { AllowedMaxClauseCount = 2 });

        // Act
        var result = await parser.ValidateSortAsync("a b c");

        // Assert
        Assert.False(result.IsValid);
        Assert.Equal(QueryTypes.Sort, result.QueryType);
    }

    [Fact]
    public async Task ValidateQueryAsync_WithShouldThrowAndClauseCountOverLimit_Throws()
    {
        // Arrange
        var parser = new ElasticQueryParser(c => c.SetLoggerFactory(Log));
        var options = new QueryValidationOptions { AllowedMaxClauseCount = 1, ShouldThrow = true };

        // Act
        var ex = await Assert.ThrowsAsync<QueryValidationException>(() => parser.ValidateQueryAsync("a b", options));

        // Assert
        Assert.Contains("clause count 2", ex.Message);
    }

    [Fact]
    public async Task BuildQueryAsync_WithIncludeExpandingOverLimit_Throws()
    {
        // Arrange
        string include = CreateOrList(2000);
        var parser = new ElasticQueryParser(c => c
            .SetLoggerFactory(Log)
            .SetValidationOptions(new QueryValidationOptions { AllowedMaxClauseCount = 250 })
            .UseIncludes(name => Task.FromResult<string?>(name == "large" ? include : null)));

        // Act
        var ex = await Assert.ThrowsAsync<QueryValidationException>(() => parser.BuildQueryAsync("tag:a OR @include:large"));

        // Assert
        Assert.Contains("clause count 2001 greater than the allowed maximum 250", ex.Message);
    }

    [Fact]
    public async Task ValidateQueryAsync_WithIncludeWithinLimit_CountsIncludedClauses()
    {
        // Arrange
        string include = CreateOrList(100);
        var parser = new ElasticQueryParser(c => c
            .SetLoggerFactory(Log)
            .UseIncludes(name => Task.FromResult<string?>(name == "small" ? include : null)));

        // Act
        var result = await parser.ValidateQueryAsync("tag:a OR @include:small", new QueryValidationOptions { AllowedMaxClauseCount = 250 });

        // Assert
        Assert.True(result.IsValid, result.Message);
        Assert.Equal(101, result.ClauseCount);
    }

    [Fact]
    public async Task ValidateQueryAsync_WithDeeplyNestedGroups_ReturnsInvalidResultWithoutVisitingTree()
    {
        // Arrange
        var parser = CreateParser(new QueryValidationOptions { AllowedMaxNodeDepth = 10 });
        string query = $"{new string('(', 300)}tag:value{new string(')', 300)}";

        // Act
        var result = await Task.Run(() => parser.ValidateQueryAsync(query), TestContext.Current.CancellationToken);

        // Assert
        Assert.False(result.IsValid);
        Assert.Equal(301, result.MaxNodeDepth);
        Assert.Contains("node depth 301 greater than the allowed maximum 10", result.Message);
    }

    [Fact]
    public async Task BuildQueryAsync_WithLargeOrListAndNoLimit_BuildsQueryOnThreadPool()
    {
        // Arrange
        var parser = new ElasticQueryParser(c => c.SetLoggerFactory(Log));
        string query = CreateOrQuery(20_000);

        // Act
        var result = await Task.Run(() => parser.BuildQueryAsync(query), TestContext.Current.CancellationToken);

        // Assert
        var orQuery = Assert.Single(result.Bool?.Filter ?? []);
        Assert.Equal(20_000, orQuery.Bool?.Should?.Count);
    }

    private ElasticQueryParser CreateParser(QueryValidationOptions options)
    {
        return new ElasticQueryParser(c => c
            .SetLoggerFactory(Log)
            .SetValidationOptions(options));
    }

    private static string CreateOrQuery(int termCount)
    {
        return $"tag:({CreateOrList(termCount)})";
    }

    private static string CreateOrList(int termCount)
    {
        return String.Join(" OR ", Enumerable.Range(0, termCount).Select(i => $"value{i}"));
    }
}
