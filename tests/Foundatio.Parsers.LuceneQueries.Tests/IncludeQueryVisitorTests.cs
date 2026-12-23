using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Foundatio.Parsers.LuceneQueries.Extensions;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Foundatio.Parsers.LuceneQueries.Visitors;
using Foundatio.Xunit;
using Xunit;

namespace Foundatio.Parsers.LuceneQueries.Tests;

public class IncludeQueryVisitorTests : TestWithLoggingBase
{
    public IncludeQueryVisitorTests(ITestOutputHelper output) : base(output)
    {
        Log.DefaultLogLevel = Microsoft.Extensions.Logging.LogLevel.Trace;
    }

    [Theory]
    [InlineData("+@include:inner", "+", null)]
    [InlineData("-@include:inner", "-", null)]
    [InlineData("NOT @include:inner", null, true)]
    public async Task IncludeVisitor_WithOuterOperator_PreservesInnerOperatorAndParentLinks(string query, string? prefix, bool? negated)
    {
        // Arrange
        var root = new LuceneQueryParser().Parse(query);
        var includes = new Dictionary<string, string> { { "inner", "NOT field:value" } };

        // Act
        var resolved = await IncludeVisitor.RunAsync(root, includes);

        // Assert
        Assert.Same(root, resolved);
        var outer = Assert.IsType<GroupNode>(root.Left);
        var inner = Assert.IsType<GroupNode>(outer.Left);
        Assert.Equal(prefix, outer.Prefix);
        Assert.Equal(negated, outer.IsNegated);
        Assert.Equal("(NOT field:value)", inner.ToString());
        Assert.Same(root, outer.Parent);
        Assert.Same(outer, inner.Parent);
    }

    [Theory]
    [InlineData("(")]
    [InlineData("@include:broken")]
    [InlineData("@include:outer")]
    public async Task IncludeVisitor_AfterFailedExpansion_AllowsRetry(string expression)
    {
        // Arrange
        var parser = new LuceneQueryParser();
        var context = new QueryVisitorContext();
        var includes = new Dictionary<string, string> { { "outer", expression }, { "broken", "(" } };

        await IncludeVisitor.RunAsync(parser.Parse("@include:outer"), includes, context);
        Assert.False(context.IsValid());
        context.ValidationResult = null;
        includes["outer"] = "field:value";

        // Act
        var resolved = await IncludeVisitor.RunAsync(parser.Parse("@include:outer"), includes, context);

        // Assert
        Assert.True(context.IsValid(), context.GetValidationResult().Message);
        Assert.Equal("(field:value)", resolved!.ToString());
    }

    [Fact]
    public async Task CanExpandIncludesAsync()
    {
        var parser = new LuceneQueryParser();
        var result = await parser.ParseAsync("@include:other");
        var includes = new Dictionary<string, string> { { "other", "field:value" } };
        Assert.NotNull(result);
        var resolved = await IncludeVisitor.RunAsync(result, includes);
        Assert.NotNull(resolved);
        Assert.Equal("(field:value)", resolved.ToString());
    }

    [Fact]
    public async Task CanSkipIncludes()
    {
        var parser = new LuceneQueryParser();
        var result = await parser.ParseAsync("outter @include:other @skipped:(other stuff @include:other)");
        var includes = new Dictionary<string, string> {
                { "other", "field:value" },
                { "nested", "field:value @include:other" }
            };
        Assert.NotNull(result);
        var resolved = await IncludeVisitor.RunAsync(result, includes, shouldSkipInclude: (_, _) => true);
        Assert.NotNull(resolved);
        Assert.Equal("outter @include:other @skipped:(other stuff @include:other)", resolved.ToString());

        resolved = await IncludeVisitor.RunAsync(result, includes, shouldSkipInclude: ShouldSkipInclude);
        Assert.NotNull(resolved);
        Assert.Equal("outter (field:value) @skipped:(other stuff @include:other)", resolved.ToString());

        resolved = await IncludeVisitor.RunAsync(result, includes, shouldSkipInclude: (n, ctx) => !ShouldSkipInclude(n, ctx));
        Assert.NotNull(resolved);
        Assert.Equal("outter (field:value) @skipped:(other stuff (field:value))", resolved.ToString());

        var nestedResult = await parser.ParseAsync("outter @skipped:(other stuff @include:nested)");
        Assert.NotNull(nestedResult);
        resolved = await IncludeVisitor.RunAsync(nestedResult, includes, shouldSkipInclude: ShouldSkipInclude);
        Assert.NotNull(resolved);
        Assert.Equal("outter @skipped:(other stuff @include:nested)", resolved.ToString());
    }

    private bool ShouldSkipInclude(TermNode node, IQueryVisitorContext context)
    {
        var current = node.Parent;
        while (current != null)
        {
            if (current is GroupNode groupNode && groupNode.Field == "@skipped")
                return true;

            current = current.Parent;
        }

        return false;
    }

    [Fact]
    public async Task CanHandleRecursiveInclude()
    {
        var parser = new LuceneQueryParser();
        var result = await parser.ParseAsync("field1:value1 @include:include1");
        var includes = new Dictionary<string, string> {
            { "include1", "@include:include2" },
            { "include2", "@include:include1" }
        };

        var context = new QueryVisitorContext();
        Assert.NotNull(result);
        await IncludeVisitor.RunAsync(result, includes, context);
        var validationResult = context.GetValidationResult();
        Assert.False(validationResult.IsValid);
        Assert.Contains("Recursive", validationResult.Message);
        Assert.Contains("include1", validationResult.Message);
    }

    [Fact]
    public async Task CanHandleUnresolvedIncludes()
    {
        var parser = new LuceneQueryParser();
        var result = await parser.ParseAsync("field1:value1 @include:include1");
        var includes = new Dictionary<string, string> {
            { "include2", "field1:value1" }
        };

        var context = new QueryVisitorContext();
        Assert.NotNull(result);
        await IncludeVisitor.RunAsync(result, includes, context);
        var validationResult = context.GetValidationResult();
        Assert.Contains("include1", validationResult.UnresolvedIncludes);
        Assert.False(validationResult.IsValid);
        Assert.Contains("Unresolved", validationResult.Message);
        Assert.Contains("include1", validationResult.Message);
    }

    [Fact]
    public async Task CanHandleIncludeResolverError()
    {
        var parser = new LuceneQueryParser();
        var result = await parser.ParseAsync("field1:value1 @include:include1");

        var context = new QueryVisitorContext();
        Assert.NotNull(result);
        await IncludeVisitor.RunAsync(result, _ => throw new ApplicationException("Bam"), context);
        var validationResult = context.GetValidationResult();
        Assert.Contains("include1", validationResult.UnresolvedIncludes);
        Assert.False(validationResult.IsValid);
        Assert.Contains("Error in include resolver", validationResult.Message);
        Assert.Contains("include1", validationResult.Message);
    }

    [Fact]
    public async Task CanHandleIncludeUsedMultipleTimes()
    {
        var parser = new LuceneQueryParser();
        var result = await parser.ParseAsync("field1:value1 @include:include1 @include:include1");
        var includes = new Dictionary<string, string> {
            { "include1", "field1:value2" }
        };

        var context = new QueryVisitorContext();
        Assert.NotNull(result);
        await IncludeVisitor.RunAsync(result, includes, context);
        Assert.True(context.IsValid());
    }

    [Fact]
    public async Task CanExpandIncludesWithOtherCriteriaAsync()
    {
        var parser = new LuceneQueryParser();
        var result = await parser.ParseAsync("field1:value1 @include:other");
        var includes = new Dictionary<string, string> { { "other", "field:value" } };
        Assert.NotNull(result);
        var resolved = await IncludeVisitor.RunAsync(result, includes);
        Assert.NotNull(resolved);
        Assert.Equal("field1:value1 (field:value)", resolved.ToString());
    }

    [Fact]
    public async Task CanExpandIncludesWithOtherCriteriaAndGroupingAsync()
    {
        var parser = new LuceneQueryParser();
        var result = await parser.ParseAsync("field1:value1 OR (@include:other field2:value2)");
        var includes = new Dictionary<string, string> { { "other", "field:value" } };
        Assert.NotNull(result);
        var resolved = await IncludeVisitor.RunAsync(result, includes);
        Assert.NotNull(resolved);
        Assert.Equal("field1:value1 OR ((field:value) field2:value2)", resolved.ToString());
    }

    [Fact]
    public async Task CanExpandNestedIncludesAsync()
    {
        var parser = new LuceneQueryParser();
        var result = await parser.ParseAsync("@include:other");
        var includes = new Dictionary<string, string> {
                { "other", "@include:other2" },
                { "other2", "field2:value2" }
            };
        Assert.NotNull(result);
        var resolved = await IncludeVisitor.RunAsync(result, includes);
        Assert.NotNull(resolved);
        Assert.Equal("((field2:value2))", resolved.ToString());
    }

    [Theory]
    [InlineData(QueryTypes.Aggregation, "terms:(status @include:saved)", "terms:(status @include:saved)")]
    [InlineData(QueryTypes.Aggregation, "terms:(status @exclude:/b.*/ @include:/a.*/)", "terms:(status @exclude:/b.*/ @include:/a.*/)")]
    [InlineData(QueryTypes.Aggregation, "terms:(status tophits:(_ @include:saved))", "terms:(status tophits:(_ @include:saved))")]
    [InlineData(QueryTypes.Aggregation, "terms:(status date:(created @include:saved))", "terms:(status date:(created (max:price)))")]
    [InlineData(QueryTypes.Aggregation, "date:(created @include:saved)", "date:(created (max:price))")]
    [InlineData(QueryTypes.Aggregation, "@include:saved", "(max:price)")]
    [InlineData(QueryTypes.Sort, "@include:saved", "(max:price)")]
    [InlineData(QueryTypes.Query, "terms:(status @include:saved)", "terms:(status (max:price))")]
    public async Task RunAsync_WithIncludeInGroup_ExpandsUnlessAggregationModifier(string queryType, string expression, string expected)
    {
        // Arrange
        var root = new LuceneQueryParser().Parse(expression);
        var includes = new Dictionary<string, string> { { "saved", "max:price" } };
        var context = new QueryVisitorContext { QueryType = queryType };

        // Act
        var resolved = await IncludeVisitor.RunAsync(root, includes, context);

        // Assert
        Assert.True(context.IsValid(), context.GetValidationResult().Message);
        Assert.Equal(expected, resolved!.ToString());
    }

    [Fact]
    public async Task AcceptAsync_WithCustomIncludeNameInTermsAggregation_ExpandsInclude()
    {
        // Arrange
        var root = new LuceneQueryParser().Parse("terms:(status @macro:saved @include:active)");
        var context = new QueryVisitorContext { QueryType = QueryTypes.Aggregation };
        context.SetIncludeResolver(name => Task.FromResult<string?>(name is "saved" ? "max:price" : null));

        // Act
        var resolved = await new IncludeVisitor(includeName: "macro").AcceptAsync(root, context);

        // Assert
        Assert.True(context.IsValid(), context.GetValidationResult().Message);
        Assert.Equal("terms:(status (max:price) @include:active)", resolved!.ToString());
    }
}
