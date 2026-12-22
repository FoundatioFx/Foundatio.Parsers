using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Foundatio.Parsers.LuceneQueries.Extensions;
using Foundatio.Parsers.LuceneQueries.Nodes;

namespace Foundatio.Parsers.LuceneQueries.Visitors;

public class InvertQueryVisitor : ChainableMutatingQueryVisitor
{
    public InvertQueryVisitor(IEnumerable<string>? nonInvertedFields = null)
    {
        if (nonInvertedFields != null)
            NonInvertedFields.AddRange(nonInvertedFields);
    }

    public List<string> NonInvertedFields { get; } = new List<string>();

    public override Task<IQueryNode?> VisitAsync(GroupNode node, IQueryVisitorContext context)
    {
        bool onlyNonInvertedFields = node.GetReferencedFields().All(f => NonInvertedFields.Contains(f, StringComparer.OrdinalIgnoreCase));
        bool hasNonInvertedFields = node.GetReferencedFields().Any(f => NonInvertedFields.Contains(f, StringComparer.OrdinalIgnoreCase));
        bool onlyInvertedFields = !hasNonInvertedFields;

        // don't invert groups that only contain non-inverted fields
        if (onlyNonInvertedFields)
            return Task.FromResult<IQueryNode?>(node);

        if (onlyInvertedFields)
        {
            // invert, don't visit children
            if (node.InvertNegation() is GroupNode inverted)
                node = inverted;
            else
                throw new InvalidOperationException($"InvertNegation on a GroupNode returned an unexpected type: {node.GetType().Name}");

            var alternateInvertedCriteria = context.GetAlternateInvertedCriteria();
            if (alternateInvertedCriteria != null)
                node = node.ReplaceSelf(new GroupNode
                {
                    Left = alternateInvertedCriteria,
                    Right = node.Clone(),
                    Operator = GroupOperator.Or,
                    HasParens = true
                });

            return Task.FromResult<IQueryNode?>(node);
        }

        // otherwise, continue visiting children and invert them
        return VisitMixedGroupAsync(node, context);
    }

    /// <summary>
    /// Inverts a group that references both inverted and non-inverted fields. Clauses joined by one operator
    /// without parentheses form a single list, whatever shape the parser gave the tree. The clauses are inverted
    /// one at a time until the remaining clauses only reference inverted fields; those are inverted together.
    /// </summary>
    private async Task<IQueryNode?> VisitMixedGroupAsync(GroupNode node, IQueryVisitorContext context)
    {
        var operands = GetChainOperands(node);
        if (operands.Count < 3)
            return await base.VisitAsync(node, context).AnyContext();

        int invertedTailStart = GetInvertedTailStart(operands, out bool isTailInverted);
        GroupNode? invertedTail = null;
        if (isTailInverted)
        {
            invertedTail = (GroupNode)GroupNodeBuilder.BuildBalanced(operands.GetRange(invertedTailStart, operands.Count - invertedTailStart), node.Operator);
            var head = operands.GetRange(0, invertedTailStart);
            head.Add(invertedTail);
            node.Left = head[0];
            node.Right = GroupNodeBuilder.BuildBalanced(head.GetRange(1, head.Count - 1), node.Operator);
        }

        for (int index = 0; index < invertedTailStart; index++)
            await VisitAsync(operands[index], context).AnyContext();

        if (invertedTail is not null)
            await VisitAsync(invertedTail, context).AnyContext();

        return node;
    }

    /// <summary>
    /// Finds where the clauses that are left unchanged or inverted together begin. Every clause before that
    /// index references both kinds of fields after it, so it is inverted on its own.
    /// </summary>
    private int GetInvertedTailStart(List<IQueryNode> operands, out bool isTailInverted)
    {
        isTailInverted = false;
        bool hasFields = false;
        bool hasNonInvertedFields = false;
        bool hasInvertedFields = false;
        int tailStart = operands.Count;
        for (int index = operands.Count - 1; index >= 1; index--)
        {
            foreach (string field in operands[index].GetReferencedFields())
            {
                hasFields = true;
                if (NonInvertedFields.Contains(field, StringComparer.OrdinalIgnoreCase))
                    hasNonInvertedFields = true;
                else
                    hasInvertedFields = true;
            }

            bool isMixed = hasInvertedFields && hasNonInvertedFields;
            if (index < operands.Count - 1 && !isMixed)
            {
                tailStart = index;
                isTailInverted = hasFields && !hasNonInvertedFields;
            }

            if (isMixed)
                break;
        }

        return tailStart;
    }

    private static List<IQueryNode> GetChainOperands(GroupNode node)
    {
        var operands = new List<IQueryNode>();
        var pending = new Stack<IQueryNode>();
        PushChildren(node);
        while (pending.TryPop(out var child))
        {
            if (child is GroupNode group && IsChainGroup(group, node.Operator))
            {
                PushChildren(group);
                continue;
            }

            operands.Add(child);
        }

        return operands;

        void PushChildren(GroupNode group)
        {
            if (group.Right is not null)
                pending.Push(group.Right);
            if (group.Left is not null)
                pending.Push(group.Left);
        }
    }

    private static bool IsChainGroup(GroupNode group, GroupOperator op)
    {
        return group.Operator == op && !group.HasParens && String.IsNullOrEmpty(group.Field) && group.Prefix is null
            && group.IsNegated is not true && group.Boost is null && group.Proximity is null;
    }

    public override Task<IQueryNode?> VisitAsync(IQueryNode node, IQueryVisitorContext context)
    {
        if (context.DefaultOperator == GroupOperator.Or)
            throw new ArgumentException("Queries using OR as the default operator can not be inverted.");

        if (node is GroupNode groupNode)
            return VisitAsync(groupNode, context);

        if (node is IFieldQueryNode fieldNode && NonInvertedFields.Contains(fieldNode.Field, StringComparer.OrdinalIgnoreCase))
            return Task.FromResult<IQueryNode?>(node);

        node = node.InvertNegation();

        var alternateInvertedCriteria = context.GetAlternateInvertedCriteria();
        if (alternateInvertedCriteria != null)
            node = node.ReplaceSelf(new GroupNode
            {
                Left = alternateInvertedCriteria,
                Right = node.Clone(),
                Operator = GroupOperator.Or,
                HasParens = true
            });

        return Task.FromResult<IQueryNode?>(node);
    }

    public static async Task<string?> RunAsync(IQueryNode node, IEnumerable<string>? nonInvertedFields = null, IQueryVisitorContext? context = null)
    {
        context ??= new QueryVisitorContext();
        var result = await new InvertQueryVisitor(nonInvertedFields).AcceptAsync(node, context).AnyContext();
        return result?.ToString();
    }

    public static string? Run(IQueryNode node, IEnumerable<string>? nonInvertedFields = null, IQueryVisitorContext? context = null)
    {
        return RunAsync(node, nonInvertedFields, context).GetAwaiter().GetResult();
    }
}
