using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.Parsers.LuceneQueries.Extensions;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Foundatio.Parsers.LuceneQueries.Visitors;
using Foundatio.Parsers.Tests;
using Foundatio.Xunit;
using Xunit;

namespace Foundatio.Parsers.LuceneQueries.Tests;

[Trait("TestType", "Unit")]
public class DeepQueryTests : TestWithLoggingBase
{
    private const int ClauseCount = 5000;

    public DeepQueryTests(ITestOutputHelper output) : base(output) { }

    [Theory]
    [InlineData(" OR ", " OR ")]
    [InlineData(" ", " ")]
    [InlineData(" AND ", " OR ")]
    public Task ParseAsync_WithLongClauseList_KeepsTreeAndOutput(string evenSeparator, string oddSeparator)
    {
        return SmallStack.RunAsync(async () =>
        {
            // Arrange
            string query = CreateClauseList(evenSeparator, oddSeparator);

            // Act
            var result = await new LuceneQueryParser().ParseAsync(query);

            // Assert
            Assert.NotNull(result);
            Assert.Equal(ClauseCount, CountRightNestedClauses(result));
            Assert.Equal(query, result.ToString());
            Assert.Equal(query, result.Clone().ToString());
            Assert.Equal(query, await GenerateQueryVisitor.RunAsync(result));
            Assert.Equal(ClauseCount, result.GetReferencedFields().Count);
        });
    }

    [Fact]
    public Task RunAsync_WithLongClauseList_CompletesForBuiltInVisitors()
    {
        return SmallStack.RunAsync(async () =>
        {
            // Arrange
            string query = CreateClauseList(" AND ", " OR ");
            var parser = new LuceneQueryParser();

            // Act
            string? cleaned = await CleanupQueryVisitor.RunAsync(parser.Parse(query));
            string? removed = await RemoveFieldsQueryVisitor.RunAsync(parser.Parse(query), ["f0"]);
            string? inverted = await InvertQueryVisitor.RunAsync(parser.Parse(query));
            var validation = await QueryValidator.ValidateQueryAsync(query);

            // Assert
            Assert.Equal(query, cleaned);
            Assert.Equal(query["f0:v0 AND ".Length..], removed);
            Assert.Equal($"(NOT ({query}))", inverted);
            Assert.True(validation.IsValid, validation.Message);
            Assert.Equal(ClauseCount, validation.ReferencedFields.Count);
        });
    }

    [Fact]
    public Task AcceptAsync_WithVisitorThatWalksChildrenItself_VisitsEveryTerm()
    {
        return SmallStack.RunAsync(async () =>
        {
            // Arrange
            var node = new LuceneQueryParser().Parse(CreateClauseList(" OR ", " OR "));
            var visitor = new TermCountVisitor();

            // Act
            await node.AcceptAsync(visitor, new QueryVisitorContext());

            // Assert
            Assert.Equal(ClauseCount, visitor.Count);
        });
    }

    [Fact]
    public Task AcceptAsync_WithVisitorThatLoopsOverVisitAsync_VisitsEveryTerm()
    {
        return SmallStack.RunAsync(async () =>
        {
            // Arrange
            var node = new LuceneQueryParser().Parse(CreateClauseList(" OR ", " OR "));
            var visitor = new LoopingVisitor();
            var mutatingVisitor = new LoopingMutatingVisitor();

            // Act
            await visitor.AcceptAsync(node, new QueryVisitorContext());
            await mutatingVisitor.AcceptAsync(node, new QueryVisitorContext());

            // Assert
            Assert.Equal(ClauseCount, visitor.Count);
            Assert.Equal(ClauseCount, mutatingVisitor.Count);
        });
    }

    [Fact]
    public Task AcceptAsync_WithLongClauseList_FlowsAsyncLocalsAndExceptions()
    {
        return SmallStack.RunAsync(async () =>
        {
            // Arrange
            var node = new LuceneQueryParser().Parse(CreateClauseList(" OR ", " OR "));
            var ambient = new AsyncLocal<string> { Value = "caller" };
            var visitor = new ThrowingVisitor(ambient);

            // Act
            var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => visitor.AcceptAsync(node, new QueryVisitorContext()));

            // Assert
            Assert.Equal("caller", exception.Message);
        });
    }

    [Fact]
    public Task RunAsync_WithLongIncludeChain_ExpandsEveryInclude()
    {
        return SmallStack.RunAsync(async () =>
        {
            // Arrange
            const int includeCount = 1000;
            var includes = Enumerable.Range(1, includeCount).ToDictionary(i => $"i{i}", i => i < includeCount ? $"a:{i} @include:i{i + 1}" : "a:end");
            var context = new QueryVisitorContext();

            // Act
            var result = await IncludeVisitor.RunAsync(new LuceneQueryParser().Parse("@include:i1"), includes, context);

            // Assert
            Assert.True(context.IsValid(), context.GetValidationMessage());
            Assert.EndsWith("(a:end" + new string(')', includeCount), result?.ToString());
        });
    }

    [Fact]
    public Task ParseAsync_InsideVisitorOfLongClauseList_ParsesEveryGroup()
    {
        return SmallStack.RunAsync(async () =>
        {
            // Arrange
            var node = new LuceneQueryParser().Parse(CreateClauseList(" OR ", " OR "));
            var visitor = new ParsingVisitor();

            // Act
            await visitor.AcceptAsync(node, new QueryVisitorContext());

            // Assert
            Assert.Equal(ClauseCount, visitor.Results.Count);
            Assert.All(visitor.Results, result => Assert.True(result.IsValid, result.Message));
        });
    }

    [Fact]
    public Task RunAsync_WithParenthesesInEveryInclude_ParsesEveryInclude()
    {
        return SmallStack.RunAsync(async () =>
        {
            // Arrange
            const int includeCount = 1500;
            var includes = Enumerable.Range(1, includeCount).ToDictionary(i => $"i{i}", i => i < includeCount ? $"(a:{i} OR @include:i{i + 1})" : "(a:end)");
            includes["x"] = "(p:1 OR q:2)";
            var listContext = new QueryVisitorContext();
            var chainContext = new QueryVisitorContext();

            // Act
            var list = await IncludeVisitor.RunAsync(new LuceneQueryParser().Parse(String.Join(" OR ", Enumerable.Repeat("@include:x", includeCount))), includes, listContext);
            var chain = await IncludeVisitor.RunAsync(new LuceneQueryParser().Parse("@include:i1"), includes, chainContext);

            // Assert
            Assert.True(listContext.IsValid(), listContext.GetValidationMessage());
            Assert.True(chainContext.IsValid(), chainContext.GetValidationMessage());
            Assert.DoesNotContain("@include", list?.ToString());
            Assert.DoesNotContain("@include", chain?.ToString());
        });
    }

    [Fact]
    public Task RunAsync_WithTooManyParenthesesInInclude_ReturnsValidationError()
    {
        return SmallStack.RunAsync(async () =>
        {
            // Arrange
            var includes = new Dictionary<string, string> { ["x"] = new string('(', 100_000) + "a" + new string(')', 100_000) };
            var context = new QueryVisitorContext();

            // Act
            await IncludeVisitor.RunAsync(new LuceneQueryParser().Parse("@include:x"), includes, context);

            // Assert
            Assert.False(context.IsValid());
            Assert.Contains("nested too deeply", context.GetValidationMessage());
        });
    }

    [Fact]
    public Task ParseAsync_WithNestedParentheses_ParsesOrThrowsFormatException()
    {
        return SmallStack.RunAsync(async () =>
        {
            // Arrange
            string supported = new string('(', 200) + "a" + new string(')', 200);
            string tooDeep = new string('(', 100_000) + "a" + new string(')', 100_000);

            // Act
            var valid = await QueryValidator.ValidateQueryAsync(supported);
            var invalid = await QueryValidator.ValidateQueryAsync(tooDeep);
            var exception = await Assert.ThrowsAsync<FormatException>(() => new LuceneQueryParser().ParseAsync(tooDeep));

            // Assert
            Assert.True(valid.IsValid, valid.Message);
            Assert.False(invalid.IsValid);
            Assert.Contains("nested too deeply", invalid.Message);
            Assert.Contains("nested too deeply", exception.Message);
            Assert.NotNull(exception.Data["cursor"]);
        });
    }

    [Fact]
    public void Clone_WithDerivedGroupNode_UsesOverriddenClone()
    {
        // Arrange
        var node = new GroupNode { Left = new GroupNode { Left = new DerivedGroupNode { Left = new TermNode { Term = "a" } } } };

        // Act
        var clone = (GroupNode)node.Clone();

        // Assert
        var derived = Assert.IsType<DerivedGroupNode>(Assert.IsType<GroupNode>(clone.Left).Left);
        Assert.Same(clone.Left, derived.Parent);
        Assert.Equal("a", clone.ToString());
    }

    private static string CreateClauseList(string evenSeparator, string oddSeparator)
    {
        return String.Concat(Enumerable.Range(0, ClauseCount).Select(i =>
            $"f{i}:v{i}" + (i == ClauseCount - 1 ? "" : i % 2 == 0 ? evenSeparator : oddSeparator)));
    }

    private static int CountRightNestedClauses(IQueryNode node)
    {
        int count = 1;
        while (node is GroupNode { Left: TermNode, Right: { } right })
        {
            count++;
            node = right;
        }

        return node is TermNode ? count : 0;
    }

    private sealed class TermCountVisitor : IQueryNodeVisitor
    {
        public int Count { get; private set; }

        public async Task<IQueryNode?> VisitAsync(IQueryNode node, IQueryVisitorContext context)
        {
            if (node is TermNode)
                Count++;

            foreach (var child in node.Children)
                await child.AcceptAsync(this, context);

            return node;
        }
    }

    private sealed class ParsingVisitor : ChainableQueryVisitor
    {
        public List<QueryValidationResult> Results { get; } = [];

        public override async Task VisitAsync(TermNode node, IQueryVisitorContext context)
        {
            Results.Add(await QueryValidator.ValidateQueryAsync("(a:1 OR b:2)"));
        }
    }

    private sealed class LoopingVisitor : ChainableQueryVisitor
    {
        public int Count { get; private set; }

        public override async Task VisitAsync(GroupNode node, IQueryVisitorContext context)
        {
            foreach (var child in node.Children)
                await VisitAsync(child, context);
        }

        public override void Visit(TermNode node, IQueryVisitorContext context) => Count++;
    }

    private sealed class LoopingMutatingVisitor : ChainableMutatingQueryVisitor
    {
        public int Count { get; private set; }

        public override async Task<IQueryNode?> VisitAsync(GroupNode node, IQueryVisitorContext context)
        {
            foreach (var child in node.Children)
                await VisitAsync(child, context);

            return node;
        }

        public override IQueryNode Visit(TermNode node, IQueryVisitorContext context)
        {
            Count++;
            return node;
        }
    }

    private sealed class ThrowingVisitor(AsyncLocal<string> ambient) : ChainableQueryVisitor
    {
        public override void Visit(TermNode node, IQueryVisitorContext context)
        {
            if (node.Field is "f2000")
                throw new InvalidOperationException(ambient.Value);
        }
    }

    private sealed class DerivedGroupNode : GroupNode
    {
        public override IQueryNode Clone() => CopyTo(new DerivedGroupNode());
    }
}
