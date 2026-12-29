using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Foundatio.Parsers.LuceneQueries.Extensions;
using Foundatio.Parsers.LuceneQueries.Nodes;

namespace Foundatio.Parsers.LuceneQueries.Visitors;

public delegate bool ShouldSkipIncludeFunc(TermNode node, IQueryVisitorContext context);
public delegate Task<string?> IncludeResolver(string name);

public class IncludeVisitor : ChainableMutatingQueryVisitor
{
    private readonly LuceneQueryParser _parser = new();
    private readonly ShouldSkipIncludeFunc? _shouldSkipInclude;
    private readonly string _includeName;

    public IncludeVisitor(ShouldSkipIncludeFunc? shouldSkipInclude = null, string includeName = "include")
    {
        _shouldSkipInclude = shouldSkipInclude;
        _includeName = includeName;
    }

    public override async Task<IQueryNode?> VisitAsync(TermNode node, IQueryVisitorContext context)
    {
        if (String.IsNullOrEmpty(node.Term))
            return node;

        if (node.Field != "@" + _includeName || (_shouldSkipInclude != null && _shouldSkipInclude(node, context)))
            return node;

        var includeResolver = context.GetIncludeResolver();
        if (includeResolver == null)
            return node;

        if (context.QueryType is QueryTypes.Aggregation && node.Field is "@include" && IsAggregationIncludeModifier(node))
            return node;

        var includes = context.GetValidationResult().ReferencedIncludes;
        includes.Add(node.Term);

        // The expanded aggregations would reach the request without any validation limits applied to them.
        if (node.IsValidated())
        {
            context.AddValidationError($"Aggregation {_includeName} ({node.Term}) must be expanded before validation.");
            return node;
        }

        var includeStack = context.GetIncludeStack();
        if (includeStack.Contains(node.Term))
        {
            context.AddValidationError($"Recursive {_includeName} ({node.Term})");
            return node;
        }

        try
        {
            string? includedQuery = await includeResolver(node.Term).AnyContext();
            if (includedQuery == null)
            {
                context.AddValidationError($"Unresolved {_includeName} ({node.Term})");
                context.GetValidationResult().UnresolvedIncludes.Add(node.Term);
            }

            if (String.IsNullOrEmpty(includedQuery))
                return node;

            includeStack.Push(node.Term);
            GroupNode result;
            try
            {
                var parsed = await _parser.ParseAsync(includedQuery).AnyContext()
                    ?? throw new InvalidOperationException($"Parser returned null for included query: {includedQuery}");
                result = (GroupNode)parsed;
                result.HasParens = true;
                await VisitAsync(result, context).AnyContext();
            }
            finally
            {
                includeStack.Pop();
            }

            // Operation types were already assigned around this include, so the expanded nodes would miss them.
            if (node.GetOperationTypeVisitor() is { } operationTypeVisitor)
                await operationTypeVisitor.AcceptAsync(result, context).AnyContext();

            if (context.QueryType is QueryTypes.Query && (node.Prefix is not null || node.IsNegated is true
                || node.Boost is not null || node.Proximity is not null))
            {
                // Keep the outer operators separate from operators inside the include.
                result = new GroupNode
                {
                    Left = result,
                    HasParens = true,
                    Prefix = node.Prefix,
                    IsNegated = node.IsNegated,
                    Boost = node.Boost,
                    Proximity = node.Proximity
                };
            }

            // Ordering expansion replaces this node without retaining its operators.
            ValidationVisitor.ValidateOrderingOperators(node, context);
            return node.ReplaceSelf(result);
        }
        catch (Exception ex)
        {
            context.AddValidationError($"Error in {_includeName} resolver callback when resolving {_includeName} ({node.Term}): {ex.Message}");
            context.GetValidationResult().UnresolvedIncludes.Add(node.Term);

            return node;
        }
    }

    public static Task<IQueryNode?> RunAsync(IQueryNode node, IncludeResolver includeResolver, IQueryVisitorContextWithIncludeResolver? context = null, ShouldSkipIncludeFunc? shouldSkipInclude = null)
    {
        context ??= new QueryVisitorContext();
        context.SetIncludeResolver(includeResolver);

        return new IncludeVisitor(shouldSkipInclude).AcceptAsync(node, context);
    }

    public static IQueryNode? Run(IQueryNode node, IncludeResolver includeResolver, IQueryVisitorContextWithIncludeResolver? context = null, ShouldSkipIncludeFunc? shouldSkipInclude = null)
    {
        return RunAsync(node, includeResolver, context, shouldSkipInclude).GetAwaiter().GetResult();
    }

    public static IQueryNode? Run(IQueryNode node, Func<string, string?> includeResolver, IQueryVisitorContextWithIncludeResolver? context = null, ShouldSkipIncludeFunc? shouldSkipInclude = null)
    {
        return RunAsync(node, name => Task.FromResult<string?>(includeResolver(name)), context, shouldSkipInclude).GetAwaiter().GetResult();
    }

    public static Task<IQueryNode?> RunAsync(IQueryNode node, IDictionary<string, string> includes, IQueryVisitorContextWithIncludeResolver? context = null, ShouldSkipIncludeFunc? shouldSkipInclude = null)
    {
        return RunAsync(node, name => Task.FromResult<string?>(includes.TryGetValue(name, out var include) ? include : null), context, shouldSkipInclude);
    }

    public static IQueryNode? Run(IQueryNode node, IDictionary<string, string> includes, IQueryVisitorContextWithIncludeResolver? context = null, ShouldSkipIncludeFunc? shouldSkipInclude = null)
    {
        return RunAsync(node, includes, context, shouldSkipInclude).GetAwaiter().GetResult();
    }

    private static bool IsAggregationIncludeModifier(TermNode node)
    {
        for (var parent = node.Parent; parent is not null; parent = parent.Parent)
        {
            // AssignOperationTypeVisitor moves the operation from Field to the operation type.
            if (parent is GroupNode { Field.Length: > 0 } group)
                return (group.GetOperationType() ?? group.Field) is AggregationType.Terms or AggregationType.TopHits;
        }

        return false;
    }
}
