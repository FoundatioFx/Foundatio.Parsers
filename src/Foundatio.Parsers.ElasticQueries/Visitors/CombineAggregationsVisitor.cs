using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Aggregations;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Foundatio.Parsers.LuceneQueries.Visitors;

namespace Foundatio.Parsers.ElasticQueries.Visitors;

public class CombineAggregationsVisitor : ChainableQueryVisitor
{
    public override async Task VisitAsync(GroupNode node, IQueryVisitorContext context)
    {
        await base.VisitAsync(node, context).AnyContext();

        // Skip fieldless intermediate groups; their children are collected
        // by GetLeafFieldNodes from the nearest root or named-field ancestor.
        if (node.Parent is not null && String.IsNullOrEmpty(node.Field))
            return;

        if (context is not IElasticQueryVisitorContext)
            throw new ArgumentException("Context must be of type IElasticQueryVisitorContext", nameof(context));

        var container = await GetParentContainerAsync(node, context).AnyContext();
        var termsAggregation = container.Value as TermsAggregation;

        var nestedAggregations = new Dictionary<string, List<(IFieldQueryNode Node, AggregationMap Agg)>>();
        var regularAggregations = new List<(IFieldQueryNode Node, AggregationMap Agg)>();

        foreach (var child in GetLeafFieldNodes(node))
        {
            var aggregation = await child.GetAggregationAsync(() => child.GetDefaultAggregationAsync(context)).AnyContext();
            if (aggregation is null)
                continue;

            string? nestedPath = child.GetNestedPath();
            if (nestedPath is not null)
            {
                if (!nestedAggregations.ContainsKey(nestedPath))
                    nestedAggregations[nestedPath] = [];
                nestedAggregations[nestedPath].Add((child, aggregation));
            }
            else
            {
                regularAggregations.Add((child, aggregation));
            }
        }

        foreach (var (child, aggregation) in regularAggregations)
        {
            AddAggregation(container, termsAggregation, child, aggregation);
        }

        foreach (var (nestedPath, childAggregations) in nestedAggregations)
        {
            var nestedChain = GetNestedPathChain(nestedPath, context);
            var nestedAgg = EnsureNestedAggPath(container, nestedChain);

            foreach (var (child, aggregation) in childAggregations)
            {
                var nestedFilter = child.GetNestedFilter();
                if (nestedFilter is not null)
                {
                    var filteredAgg = new AggregationMap($"filtered_{aggregation.Name}", new AggregationFilterQuery(nestedFilter));
                    filteredAgg.Aggregations.Add(aggregation);
                    nestedAgg.Aggregations.Add(filteredAgg);

                    string bucketPrefix = BuildHierarchicalBucketPathPrefix(nestedPath, context);
                    AddTermsOrder(termsAggregation, child, aggregation, $"{bucketPrefix}filtered_{aggregation.Name}{BucketPathSeparator}");
                }
                else
                {
                    nestedAgg.Aggregations.Add(aggregation);

                    string bucketPrefix = BuildHierarchicalBucketPathPrefix(nestedPath, context);
                    AddTermsOrder(termsAggregation, child, aggregation, bucketPrefix is { Length: > 0 } ? bucketPrefix : null);
                }
            }
        }

        if (node.Parent is null)
            node.SetAggregation(container);
    }

    private static void AddAggregation(AggregationMap container, TermsAggregation? termsAggregation, IFieldQueryNode child, AggregationMap aggregation)
    {
        if (container.Value is null || container.Value.IsBucketAggregation())
        {
            container.Aggregations.Add(aggregation);
        }

        AddTermsOrder(termsAggregation, child, aggregation);
    }

    private static void AddTermsOrder(TermsAggregation? termsAggregation, IFieldQueryNode child, AggregationMap aggregation, string? bucketPathPrefix = null)
    {
        if (termsAggregation is null || child.Prefix is not "-" and not "+")
            return;

        string aggName = aggregation.Name;
        string key = bucketPathPrefix is not null ? $"{bucketPathPrefix}{aggName}" : aggName;

        termsAggregation.Order ??= new List<KeyValuePair<Field, SortOrder>>();
        termsAggregation.Order.Add(new KeyValuePair<Field, SortOrder>(key, child.Prefix is "-" ? SortOrder.Desc : SortOrder.Asc));
    }

    /// <summary>
    /// Collects the leaf IFieldQueryNode descendants. GroupNodes with a Field (explicit nested groups) are
    /// returned as-is. Clauses joined by one operator without parentheses form a list whatever shape the
    /// parser gave the tree, and the list is returned in the order a right nested list has always produced:
    /// the last two clauses first, then the remaining clauses from last to first.
    /// </summary>
    private static List<IFieldQueryNode> GetLeafFieldNodes(GroupNode node)
    {
        var leaves = new List<IFieldQueryNode>();
        AddLeafFieldNodes(node, leaves);
        return leaves;
    }

    private static void AddLeafFieldNodes(GroupNode node, List<IFieldQueryNode> leaves)
    {
        var operands = GetListOperands(node);
        if (operands.Count == 0)
            return;

        if (operands.Count == 1)
        {
            AddOperand(operands[0], leaves);
            return;
        }

        var left = operands[^2];
        var right = operands[^1];
        if (right is GroupNode rightGroup && String.IsNullOrEmpty(rightGroup.Field))
        {
            AddLeafFieldNodes(rightGroup, leaves);
            AddOperand(left, leaves);
        }
        else
        {
            AddOperand(left, leaves);
            if (right is IFieldQueryNode rightField)
                leaves.Add(rightField);
        }

        for (int index = operands.Count - 3; index >= 0; index--)
            AddOperand(operands[index], leaves);
    }

    private static void AddOperand(IQueryNode operand, List<IFieldQueryNode> leaves)
    {
        if (operand is GroupNode group && String.IsNullOrEmpty(group.Field))
            AddLeafFieldNodes(group, leaves);
        else if (operand is IFieldQueryNode field)
            leaves.Add(field);
    }

    private static List<IQueryNode> GetListOperands(GroupNode node)
    {
        var operands = new List<IQueryNode>();
        var pending = new Stack<IQueryNode>();
        PushChildren(node);
        while (pending.TryPop(out var child))
        {
            if (child is GroupNode { HasParens: false, Prefix: null, IsNegated: not true, Boost: null, Proximity: null } group
                && String.IsNullOrEmpty(group.Field) && group.Operator == node.Operator)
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

    private async Task<AggregationMap> GetParentContainerAsync(IQueryNode node, IQueryVisitorContext context)
    {
        AggregationMap? container = null;
        var currentNode = node;
        while (container is null && currentNode is not null)
        {
            IQueryNode n = currentNode;
            container = await n.GetAggregationAsync(async () =>
            {
                var result = await n.GetDefaultAggregationAsync(context).AnyContext();
                if (result is not null)
                    n.SetAggregation(result);

                return result;
            }).AnyContext();

            if (currentNode.Parent is not null)
                currentNode = currentNode.Parent;
            else
                break;
        }

        if (container is null)
        {
            container = AggregationMap.Root();
            currentNode!.SetAggregation(container);
        }

        return container;
    }

    private static AggregationMap EnsureNestedAggPath(
        AggregationMap container, IReadOnlyList<string> nestedChain)
    {
        var current = container;
        foreach (var path in nestedChain)
        {
            var name = NestedPathResolver.GetNestedAggName(path);
            var existing = current.Aggregations.FirstOrDefault(a => a.Name == name);

            if (existing is not null)
            {
                current = existing;
            }
            else
            {
                var nested = new AggregationMap(name, new NestedAggregation { Path = path });
                current.Aggregations.Add(nested);
                current = nested;
            }
        }

        return current;
    }

    private static IReadOnlyList<string> GetNestedPathChain(string deepestPath, IQueryVisitorContext context)
    {
        if (context is not IElasticQueryVisitorContext)
            return [deepestPath];

        return NestedPathResolver.GetNestedPathChain(deepestPath, context);
    }

    private static string BuildHierarchicalBucketPathPrefix(
        string deepestPath, IQueryVisitorContext context)
    {
        if (context is not IElasticQueryVisitorContext)
            return NestedPathResolver.GetNestedAggName(deepestPath) + BucketPathSeparator;

        var nestedPaths = NestedPathResolver.GetNestedPathChain(deepestPath, context);

        if (nestedPaths.Count <= 1)
            return NestedPathResolver.GetNestedAggName(deepestPath) + BucketPathSeparator;

        var parts = nestedPaths.Select(p => NestedPathResolver.GetNestedAggName(p) + BucketPathSeparator).ToList();
        return string.Join("", parts);
    }

    /// <summary>
    /// Elasticsearch bucket path separator character used to traverse nested aggregation hierarchy
    /// (e.g., "nested_parent>nested_parent.child>terms_field").
    /// </summary>
    private const string BucketPathSeparator = ">";
}
