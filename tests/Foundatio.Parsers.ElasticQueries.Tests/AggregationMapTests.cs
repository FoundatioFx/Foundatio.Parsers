using System;
using Elastic.Clients.Elasticsearch.Aggregations;
using Foundatio.Xunit;
using Xunit;

namespace Foundatio.Parsers.ElasticQueries.Tests;

public class AggregationMapTests : TestWithLoggingBase
{
    public AggregationMapTests(ITestOutputHelper output) : base(output) { }

    [Fact]
    public void ToDictionary_WithDeeplyNestedAggregations_ThrowsInsufficientExecutionStackException()
    {
        // Arrange
        var root = AggregationMap.Root();
        var current = root;
        for (int i = 0; i < 100_000; i++)
        {
            var child = new AggregationMap($"terms_field{i}", new TermsAggregation { Field = $"field{i}" });
            current.Aggregations.Add(child);
            current = child;
        }

        // Act & Assert
        Assert.Throws<InsufficientExecutionStackException>(() => root.ToDictionary());
    }
}
