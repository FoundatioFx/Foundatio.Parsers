using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using Foundatio.Parsers.LuceneQueries.Extensions;
using Foundatio.Parsers.LuceneQueries.Nodes;

namespace Foundatio.Parsers.LuceneQueries.Visitors;

public abstract class QueryNodeVisitorBase : IQueryNodeVisitor
{
    public virtual Task VisitAsync(GroupNode node, IQueryVisitorContext context)
    {
        return RuntimeHelpers.TryEnsureSufficientExecutionStack()
            ? VisitChildrenAsync(node, context)
            : StackGuard.VisitOnNewStack(VisitChildrenAsync, node, context);
    }

    private async Task VisitChildrenAsync(GroupNode node, IQueryVisitorContext context)
    {
        var visitorContext = context as QueryVisitorContext;
        var scope = visitorContext?.GetScope(node);
        bool isOutermost = visitorContext is { HasCurrentGroup: false };

        try
        {
            foreach (var child in node.Children)
            {
                visitorContext?.SetCurrentGroup(node, scope);
                await VisitAsync(child, context).AnyContext();
            }
        }
        finally
        {
            // Visiting a child group replaced the current group. The tree can change once the whole visit is over.
            if (isOutermost)
                visitorContext?.ClearCurrentGroup();
            else
                visitorContext?.SetCurrentGroup(node, scope);
        }
    }

    public virtual void Visit(TermNode node, IQueryVisitorContext context) { }

    public virtual Task VisitAsync(TermNode node, IQueryVisitorContext context)
    {
        Visit(node, context);
        return Task.CompletedTask;
    }

    public virtual void Visit(TermRangeNode node, IQueryVisitorContext context) { }

    public virtual Task VisitAsync(TermRangeNode node, IQueryVisitorContext context)
    {
        Visit(node, context);
        return Task.CompletedTask;
    }

    public virtual void Visit(ExistsNode node, IQueryVisitorContext context) { }

    public virtual Task VisitAsync(ExistsNode node, IQueryVisitorContext context)
    {
        Visit(node, context);
        return Task.CompletedTask;
    }

    public virtual void Visit(MissingNode node, IQueryVisitorContext context) { }

    public virtual Task VisitAsync(MissingNode node, IQueryVisitorContext context)
    {
        Visit(node, context);
        return Task.CompletedTask;
    }

    public virtual async Task<IQueryNode?> VisitAsync(IQueryNode node, IQueryVisitorContext context)
    {
        if (node is GroupNode groupNode)
        {
            await (RuntimeHelpers.TryEnsureSufficientExecutionStack()
                ? VisitAsync(groupNode, context)
                : StackGuard.VisitOnNewStack(VisitAsync, groupNode, context)).AnyContext();
            return node;
        }

        if (node is TermNode termNode)
        {
            await VisitAsync(termNode, context).AnyContext();
            return node;
        }

        if (node is TermRangeNode termRangeNode)
        {
            await VisitAsync(termRangeNode, context).AnyContext();
            return node;
        }

        if (node is MissingNode missingNode)
        {
            await VisitAsync(missingNode, context).AnyContext();
            return node;
        }

        if (node is ExistsNode existsNode)
        {
            await VisitAsync(existsNode, context).AnyContext();
            return node;
        }

        return node;
    }
}

public abstract class MutatingQueryNodeVisitorBase : IQueryNodeVisitor
{
    public virtual Task<IQueryNode?> VisitAsync(GroupNode node, IQueryVisitorContext context)
    {
        return RuntimeHelpers.TryEnsureSufficientExecutionStack()
            ? VisitChildrenAsync(node, context)
            : StackGuard.VisitOnNewStack(VisitChildrenAsync, node, context);
    }

    private async Task<IQueryNode?> VisitChildrenAsync(GroupNode node, IQueryVisitorContext context)
    {
        foreach (var child in node.Children)
            await VisitAsync(child, context).AnyContext();

        return node;
    }

    public virtual IQueryNode Visit(TermNode node, IQueryVisitorContext context) => node;

    public virtual Task<IQueryNode?> VisitAsync(TermNode node, IQueryVisitorContext context)
    {
        return Task.FromResult<IQueryNode?>(Visit(node, context));
    }

    public virtual IQueryNode Visit(TermRangeNode node, IQueryVisitorContext context) => node;

    public virtual Task<IQueryNode?> VisitAsync(TermRangeNode node, IQueryVisitorContext context)
    {
        return Task.FromResult<IQueryNode?>(Visit(node, context));
    }

    public virtual IQueryNode Visit(ExistsNode node, IQueryVisitorContext context) => node;

    public virtual Task<IQueryNode?> VisitAsync(ExistsNode node, IQueryVisitorContext context)
    {
        return Task.FromResult<IQueryNode?>(Visit(node, context));
    }

    public virtual IQueryNode Visit(MissingNode node, IQueryVisitorContext context) => node;

    public virtual Task<IQueryNode?> VisitAsync(MissingNode node, IQueryVisitorContext context)
    {
        return Task.FromResult<IQueryNode?>(Visit(node, context));
    }

    public virtual Task<IQueryNode?> VisitAsync(IQueryNode node, IQueryVisitorContext context)
    {
        if (node is GroupNode groupNode)
        {
            return RuntimeHelpers.TryEnsureSufficientExecutionStack()
                ? VisitAsync(groupNode, context)
                : StackGuard.VisitOnNewStack(VisitAsync, groupNode, context);
        }

        if (node is TermNode termNode)
            return VisitAsync(termNode, context);

        if (node is TermRangeNode termRangeNode)
            return VisitAsync(termRangeNode, context);

        if (node is MissingNode missingNode)
            return VisitAsync(missingNode, context);

        if (node is ExistsNode existsNode)
            return VisitAsync(existsNode, context);

        return Task.FromResult<IQueryNode?>(node);
    }
}
