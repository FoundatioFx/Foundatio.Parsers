using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch.QueryDsl;
using Foundatio.Parsers.ElasticQueries.Extensions;
using Foundatio.Parsers.LuceneQueries.Extensions;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Foundatio.Parsers.LuceneQueries.Visitors;

namespace Foundatio.Parsers.ElasticQueries.Visitors;

public class CombineQueriesVisitor : ChainableQueryVisitor
{
    public override async Task VisitAsync(GroupNode node, IQueryVisitorContext context)
    {
        if (context is not IElasticQueryVisitorContext elasticContext)
            throw new ArgumentException("Context must be of type IElasticQueryVisitorContext", nameof(context));

        // Capture the original OR operands before base visits children and caches their queries.
        // Otherwise generated group queries would be indistinguishable from custom visitor queries.
        var requiredClauses = await RequiredQueryBuilder.GetClausesAsync(node, elasticContext).AnyContext();
        await base.VisitAsync(node, context).AnyContext();

        Query? query = await node.GetQueryAsync(() => node.GetDefaultQueryAsync(context)).AnyContext();
        Query? container = query;
        var nested = query?.Nested;

        // Reset container for non-root nested groups so children combine into a fresh
        // query that becomes the NestedQuery's inner query at the end of this method.
        if (nested is not null && node.Parent is not null)
            container = null;

        // + requires this group in its parent; it must not turn +(a OR b) into +(a AND b).
        var op = node.GetOperator(elasticContext);

        // Apply a group's boost only after required clauses and nested filters are assembled.
        // Boosting individual children would change their relative scores or skip branches.
        if (requiredClauses is not null)
        {
            var requiredQuery = await RequiredQueryBuilder.BuildAsync(requiredClauses, nested is null ? container : null, elasticContext).AnyContext();
            if (nested is not null)
            {
                nested.Query = ApplyNestedFilter(requiredQuery, node.GetNestedFilter());
                node.SetQuery(QueryTerm.ApplyGroupBoost(nested, node, context));
            }
            else
            {
                node.SetQuery(QueryTerm.ApplyGroupBoost(requiredQuery, node, context));
            }

            return;
        }

        var nestedQueries = new Dictionary<string, List<(IFieldQueryNode Node, Query InnerQuery)>>();
        var regularQueries = new List<(IFieldQueryNode Node, Query Query)>();

        foreach (var child in node.Children.OfType<IFieldQueryNode>())
        {
            var childQuery = await child.GetQueryAsync(() => child.GetDefaultQueryAsync(context)).AnyContext();
            if (childQuery is null)
            {
                if (child.IsRequired() && !child.IsExcluded())
                    context.AddValidationError($"A required clause did not produce a query: {child}");

                continue;
            }

            // Explicit nested groups (e.g., nested:(...)) were already combined by a recursive
            // visit, so treat them as atomic queries rather than coalescing their inner queries.
            bool isExplicitNestedGroup = child is GroupNode groupChild && groupChild.GetNestedPath() is not null;

            var childNested = childQuery.Nested;
            if (childNested is not null && childNested.Path is not null && !isExplicitNestedGroup)
            {
                string pathKey = childNested.Path.ToString();
                if (!nestedQueries.ContainsKey(pathKey))
                    nestedQueries[pathKey] = [];
                nestedQueries[pathKey].Add((child, childNested.Query));
            }
            else
            {
                regularQueries.Add((child, childQuery));
            }
        }

        bool useScoring = elasticContext.UseScoring;

        foreach (var (child, childQuery) in regularQueries)
        {
            Query? q = childQuery;
            if (child.IsExcluded())
                q = !q;

            bool isImplicitGroup = child is GroupNode childGroup && RequiredQueryBuilder.HasNoModifiers(childGroup);
            container = isImplicitGroup
                ? CombineWithList(container, q, op, useScoring)
                : Combine(container, q, op, useScoring);
        }

        // Build nested queries per path, then nest child paths inside parent paths
        var builtNestedQueries = new Dictionary<string, Query>();
        var negatedNestedQueries = new Dictionary<string, List<Query>>();

        foreach (var (path, pathQueries) in nestedQueries)
        {
            Query? combinedInner = null;
            List<Query>? filteredChildren = null;

            foreach (var (child, innerQuery) in pathQueries)
            {
                Query q = innerQuery;

                var childFilter = child.GetNestedFilter();
                if (childFilter is not null)
                {
                    q = ApplyNestedFilter(q, childFilter);
                    if (child.IsExcluded())
                    {
                        if (!negatedNestedQueries.ContainsKey(path))
                            negatedNestedQueries[path] = new List<Query>();
                        negatedNestedQueries[path].Add(new NestedQuery(path, q));
                        continue;
                    }

                    (filteredChildren ??= []).Add(q);
                    continue;
                }

                if (child.IsExcluded())
                {
                    if (!negatedNestedQueries.ContainsKey(path))
                        negatedNestedQueries[path] = new List<Query>();
                    negatedNestedQueries[path].Add(new NestedQuery(path, q));
                    continue;
                }

                combinedInner = Combine(combinedInner, q, op, useScoring);
            }

            if (filteredChildren is { Count: > 0 })
            {
                Query filteredQuery = filteredChildren.Count is 1
                    ? filteredChildren[0]
                    : op is GroupOperator.Or
                        ? new BoolQuery { Should = filteredChildren }
                        : new BoolQuery { Must = filteredChildren };
                combinedInner = Combine(combinedInner, filteredQuery, op, useScoring);
            }

            if (combinedInner is not null)
                builtNestedQueries[path] = new NestedQuery(path, combinedInner);
        }

        // Nest child paths inside their parent paths (deepest first).
        // Both positive and negated child nested queries are folded into parent nested queries.
        // Include shared ancestor paths so sibling children (e.g., parent.childA + parent.childB)
        // are correlated within the same parent nested query.
        var originalPaths = builtNestedQueries.Keys.Union(negatedNestedQueries.Keys).Distinct().ToList();
        var allPaths = new HashSet<string>(originalPaths);

        var ancestorUseCounts = new Dictionary<string, int>();
        foreach (var path in originalPaths)
        {
            var chain = NestedPathResolver.GetNestedPathChain(path, context);
            foreach (var ancestor in chain.Take(chain.Count - 1))
                ancestorUseCounts[ancestor] = ancestorUseCounts.GetValueOrDefault(ancestor) + 1;
        }

        foreach (var (ancestor, count) in ancestorUseCounts)
        {
            if (count > 1 || originalPaths.Contains(ancestor))
                allPaths.Add(ancestor);
        }

        var sortedPaths = allPaths.OrderByDescending(p => p.Length).ToList();
        foreach (string childPath in sortedPaths)
        {
            string? parentPath = sortedPaths.FirstOrDefault(p =>
                p.Length < childPath.Length && childPath.StartsWith(p + "."));

            if (parentPath is null)
                continue;

            // Collect child queries to fold into the parent nested query's inner query.
            Query? childInner = null;

            if (builtNestedQueries.TryGetValue(childPath, out var childPositive))
            {
                childInner = Combine(childInner, childPositive, op, useScoring);
                builtNestedQueries.Remove(childPath);
            }

            if (negatedNestedQueries.TryGetValue(childPath, out var childNegated))
            {
                foreach (var negated in childNegated)
                    childInner = Combine(childInner, !negated, op, useScoring);

                negatedNestedQueries.Remove(childPath);
            }

            if (childInner is null)
                continue;

            // Get or create the parent nested query, then fold child into its inner query.
            if (builtNestedQueries.TryGetValue(parentPath, out var existingParent) && existingParent.Nested is { } parentNested)
            {
                parentNested.Query = Combine(parentNested.Query, childInner, op, useScoring)!;
            }
            else
            {
                builtNestedQueries[parentPath] = new NestedQuery(parentPath, childInner);
            }
        }

        foreach (var (_, nestedQuery) in builtNestedQueries)
        {
            container = Combine(container, nestedQuery, op, useScoring);
        }

        // Any remaining negated nested queries that have no parent get combined at top level
        foreach (var (_, negatedList) in negatedNestedQueries)
        {
            foreach (var negated in negatedList)
                container = Combine(container, !negated, op, useScoring);
        }

        // If we have OR clauses and the container is a BoolQuery with only should clauses,
        // set minimum_should_match = 1 so at least one clause must match.
        if (op is GroupOperator.Or && container?.Bool is { } boolQuery)
        {
            bool isRootQuery = node.Parent is null;
            bool parentUsesAndOperator = node.Parent is GroupNode parentGroup && parentGroup.GetOperator(elasticContext) is GroupOperator.And;
            bool shouldSetMinimumShouldMatch = isRootQuery || (node.HasParens && parentUsesAndOperator);

            if (shouldSetMinimumShouldMatch)
            {
                bool hasOnlyShouldClauses = boolQuery.Should is { Count: > 0 }
                    && (boolQuery.Must is null or { Count: 0 })
                    && (boolQuery.Filter is null or { Count: 0 });

                if (hasOnlyShouldClauses && boolQuery.MinimumShouldMatch is null)
                {
                    boolQuery.MinimumShouldMatch = 1;
                }
            }
        }

        if (nested is not null)
        {
            if (container is null)
            {
                node.RemoveQuery();
                return;
            }

            var groupNestedFilter = node.GetNestedFilter();
            if (groupNestedFilter is not null)
            {
                nested.Query = ApplyNestedFilter(container, groupNestedFilter);
            }
            else
            {
                nested.Query = container;
            }

            node.SetQuery(QueryTerm.ApplyGroupBoost(nested, node, context));
        }
        else
        {
            node.SetQuery(QueryTerm.ApplyGroupBoost(container, node, context));
        }
    }

    /// <summary>
    /// Adds a clause in front of the list built for the rest of the clauses. Each clause of <c>a OR b OR c</c> is one level
    /// deeper in the tree, so copying the list at every level would make long lists slow. Only a <see cref="ClauseList"/>
    /// is changed: other lists can belong to a query that a custom visitor shares.
    /// </summary>
    private static Query? CombineWithList(Query? left, Query? right, GroupOperator op, bool useScoring)
    {
        if (left is null || left.Bool is not null || right?.Bool is not { } rightBool)
            return Combine(left, right, op, useScoring);

        if (op is GroupOperator.Or && rightBool is { Should.Count: > 0, Must: null, Filter: null, MustNot: null, MinimumShouldMatch: null, Boost: null, QueryName: null })
            return new BoolQuery { Should = Prepend(left, rightBool.Should) };

        if (op is GroupOperator.And && !useScoring && right.IsFilterOnlyBoolQuery())
            return new BoolQuery { Filter = Prepend(left, rightBool.Filter!) };

        return Combine(left, right, op, useScoring);
    }

    private static ClauseList Prepend(Query clause, ICollection<Query> clauses)
    {
        var list = clauses as ClauseList ?? new ClauseList(clauses);
        list.Insert(0, clause);

        return list;
    }

    private sealed class ClauseList(IEnumerable<Query> clauses) : List<Query>(clauses);

    private static Query? Combine(Query? left, Query? right, GroupOperator op, bool useScoring = true)
    {
        if (left is null)
            return right;

        if (right is null)
            return left;

        if (op is GroupOperator.And)
        {
            if (!useScoring)
            {
                var filters = new List<Query>();
                AddToFilterList(filters, left);
                AddToFilterList(filters, right);
                return new BoolQuery { Filter = filters };
            }

            return left & right;
        }

        if (op is GroupOperator.Or)
            return left | right;

        return left;
    }

    private static void AddToFilterList(List<Query> filters, Query? query)
    {
        if (query is null)
            return;

        if (query.IsFilterOnlyBoolQuery() && query.Bool is { Filter: { } existingFilters })
        {
            filters.AddRange(existingFilters);
        }
        else
        {
            filters.Add(query);
        }
    }


    private static Query ApplyNestedFilter(Query query, Query? filter)
    {
        if (filter is null)
            return query;

        if (query.Bool is { } existingBool
            && existingBool.Must is { Count: > 0 }
            && existingBool.Should is null or { Count: 0 }
            && existingBool.MustNot is null or { Count: 0 })
        {
            existingBool.Filter = existingBool.Filter is { Count: > 0 }
                ? [.. existingBool.Filter, filter]
                : [filter];
            return query;
        }

        return new BoolQuery
        {
            Must = [query],
            Filter = [filter]
        };
    }
}
