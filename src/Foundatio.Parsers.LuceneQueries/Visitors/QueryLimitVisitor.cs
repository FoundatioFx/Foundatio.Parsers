using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Threading.Tasks;
using Foundatio.Parsers.LuceneQueries.Extensions;
using Foundatio.Parsers.LuceneQueries.Nodes;

namespace Foundatio.Parsers.LuceneQueries.Visitors;

/// <summary>
/// Enforces <see cref="QueryValidationOptions.AllowedMaxClauseCount"/> and <see cref="QueryValidationOptions.AllowedMaxNodeDepth"/>
/// before the recursive visitors run. The tree is walked with an explicit stack, so a query that is too large for the
/// call stack is rejected instead of ending the process. A rejected query stops the visitor chain.
/// </summary>
public class QueryLimitVisitor : ChainableQueryVisitor
{
    public override Task<IQueryNode?> AcceptAsync(IQueryNode node, IQueryVisitorContext context)
    {
        if (!TryGetLimits(context, out var options))
            return Task.FromResult<IQueryNode?>(node);

        var (clauseCount, nodeDepth) = Measure(node, GetNodeDepth(node.Parent));
        var result = context.GetValidationResult();
        result.ClauseCount = clauseCount;
        if (IsWithinLimits(context, options, result, nodeDepth))
            return Task.FromResult<IQueryNode?>(node);

        if (options.ShouldThrow)
            throw new QueryValidationException($"Invalid query: {result.Message}", result);

        return Task.FromResult<IQueryNode?>(null);
    }

    /// <summary>
    /// Adds the clauses of an expanded include to the running clause count and checks the depth it reaches
    /// where it replaces <paramref name="includeNode"/>. Returns false when the include must not be expanded.
    /// </summary>
    internal static bool TryAddInclude(IQueryNode includeNode, GroupNode include, IQueryVisitorContext context)
    {
        if (!TryGetLimits(context, out var options))
            return true;

        var (clauseCount, nodeDepth) = Measure(include, GetNodeDepth(includeNode.Parent));
        var result = context.GetValidationResult();

        // The include replaces the clause that referenced it.
        result.ClauseCount += clauseCount - 1;
        return IsWithinLimits(context, options, result, nodeDepth);
    }

    private static bool TryGetLimits(IQueryVisitorContext context, [NotNullWhen(true)] out QueryValidationOptions? options)
    {
        if (!context.HasValidationOptions())
        {
            options = null;
            return false;
        }

        options = context.GetValidationOptions();
        return options.AllowedMaxClauseCount > 0 || options.AllowedMaxNodeDepth > 0;
    }

    private static bool IsWithinLimits(IQueryVisitorContext context, QueryValidationOptions options, QueryValidationResult result, int nodeDepth)
    {
        result.MaxNodeDepth = Math.Max(result.MaxNodeDepth, nodeDepth);

        bool hasTooManyClauses = options.AllowedMaxClauseCount > 0 && result.ClauseCount > options.AllowedMaxClauseCount;
        bool isTooDeep = options.AllowedMaxNodeDepth > 0 && result.MaxNodeDepth > options.AllowedMaxNodeDepth;
        if (!hasTooManyClauses && !isTooDeep)
            return true;

        result.QueryType = context.QueryType;
        if (hasTooManyClauses)
            context.AddValidationError($"Query has a clause count {result.ClauseCount} greater than the allowed maximum {options.AllowedMaxClauseCount}.");

        if (isTooDeep)
            context.AddValidationError($"Query has a node depth {result.MaxNodeDepth} greater than the allowed maximum {options.AllowedMaxNodeDepth}.");

        return false;
    }

    /// <summary>
    /// Counts every node that is not a group and finds the deepest node depth, counted the way
    /// <see cref="ValidationVisitor"/> counts it: one level for the query and one for each group in parentheses.
    /// </summary>
    private static (int ClauseCount, int NodeDepth) Measure(IQueryNode root, int rootParentDepth)
    {
        int clauseCount = 0;
        int maxNodeDepth = rootParentDepth;
        var pending = new Stack<(IQueryNode Node, int ParentDepth)>();
        pending.Push((root, rootParentDepth));
        while (pending.TryPop(out var item))
        {
            if (item.Node is not GroupNode group)
            {
                clauseCount++;
                continue;
            }

            int depth = group.HasParens ? item.ParentDepth + 1 : item.ParentDepth;
            maxNodeDepth = Math.Max(maxNodeDepth, depth);

            if (group.Right is not null)
                pending.Push((group.Right, depth));
            if (group.Left is not null)
                pending.Push((group.Left, depth));
        }

        return (clauseCount, maxNodeDepth);
    }

    private static int GetNodeDepth(IQueryNode? node)
    {
        int depth = 1;
        for (var current = node; current is not null; current = current.Parent)
        {
            if (current is GroupNode { HasParens: true })
                depth++;
        }

        return depth;
    }

    public static Task<IQueryNode?> RunAsync(IQueryNode node, IQueryVisitorContextWithValidation? context = null)
    {
        context ??= new QueryVisitorContext();
        return new QueryLimitVisitor().AcceptAsync(node, context);
    }
}
