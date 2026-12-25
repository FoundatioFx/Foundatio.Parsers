using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Foundatio.Parsers.LuceneQueries.Extensions;
using Foundatio.Parsers.LuceneQueries.Nodes;

namespace Foundatio.Parsers.LuceneQueries.Visitors;

public class ValidationVisitor : ChainableQueryVisitor
{
    public override Task<IQueryNode?> VisitAsync(IQueryNode node, IQueryVisitorContext context)
    {
        if (HasTooManyClauses(context))
            return Task.FromResult<IQueryNode?>(node);

        // Assigning an operation type moves an aggregation's field term into the group, so the group counts for it.
        if (node is not GroupNode || node.HasOperationType())
            context.GetValidationResult().ClauseCount++;

        return base.VisitAsync(node, context);
    }

    public override async Task VisitAsync(GroupNode node, IQueryVisitorContext context)
    {
        var validationResult = context.GetValidationResult();

        if (node.HasParens)
            validationResult.CurrentNodeDepth++;

        if (!String.IsNullOrEmpty(node.Field))
            AddField(validationResult, node, context);

        AddOperation(validationResult, node.GetOperationType(), node.Field);
        ValidateOrderingOperators(node, context);
        await base.VisitAsync(node, context).AnyContext();

        if (node.HasParens)
            validationResult.CurrentNodeDepth--;
    }

    public override void Visit(TermNode node, IQueryVisitorContext context)
    {
        var validationResult = context.GetValidationResult();
        AddField(validationResult, node, context);
        AddOperation(validationResult, node.GetOperationType(), node.Field);
        ValidateOrderingOperators(node, context);

        var validationOptions = context.GetValidationOptions();
        // Quoted terms treat wildcards as literals; regex metacharacters belong to a separate
        // syntax. Only unquoted, non-regex terms are subject to the leading-wildcard policy.
        if (validationOptions is { AllowLeadingWildcards: false } && !node.IsQuotedTerm && !node.IsRegexTerm
            && node.Term != null && (node.Term.StartsWith("*") || node.Term.StartsWith("?")))
            context.AddValidationError("Terms must not start with a wildcard: " + node.Term);
    }

    public override void Visit(TermRangeNode node, IQueryVisitorContext context)
    {
        var validationResult = context.GetValidationResult();
        AddField(validationResult, node, context);
        AddOperation(validationResult, node.GetOperationType(), node.Field);
        ValidateOrderingOperators(node, context);
    }

    public override void Visit(ExistsNode node, IQueryVisitorContext context)
    {
        var validationResult = context.GetValidationResult();
        AddField(validationResult, node, context);
        AddOperation(validationResult, "exists", node.Field);
        ValidateOrderingOperators(node, context);
    }

    public override void Visit(MissingNode node, IQueryVisitorContext context)
    {
        var validationResult = context.GetValidationResult();
        AddField(validationResult, node, context);
        AddOperation(validationResult, "missing", node.Field);
        ValidateOrderingOperators(node, context);
    }

    /// <summary>
    /// Sort and aggregation ordering is explicit: only the <c>+</c> (ascending) and <c>-</c> (descending)
    /// prefixes convey direction. Boolean negation operators (<c>NOT</c> and its <c>!</c> alias) remain query
    /// operators and are rejected here rather than silently interpreted as a direction or silently ignored.
    /// </summary>
    internal static void ValidateOrderingOperators(IFieldQueryNode node, IQueryVisitorContext context, string? fieldName = null)
    {
        if (context.QueryType is not (QueryTypes.Sort or QueryTypes.Aggregation))
            return;

        if (node.IsNegated is not true && node.Prefix is not "!")
            return;

        string @operator = node.IsNegated is true ? "NOT" : "!";
        string expression = context.QueryType is QueryTypes.Sort ? "sort" : "aggregation";
        fieldName ??= node.Field;
        string field = String.IsNullOrEmpty(fieldName) ? String.Empty : $" for field ({fieldName})";

        context.AddValidationError($"Boolean operator ({@operator}) is not supported in {expression} expressions{field}: use + for ascending or - for descending order.");
    }

    private void AddField(QueryValidationResult validationResult, IFieldQueryNode node, IQueryVisitorContext context)
    {
        if (validationResult == null)
            return;

        if (!String.IsNullOrEmpty(node.Field))
        {
            if (node.Field.StartsWith("@"))
                return;

            var originalField = node.GetOriginalField();
            if (originalField is not null)
                validationResult.ReferencedFields.Add(originalField);
        }
        else
        {
            string[]? fields = node.GetDefaultFields(context.DefaultFields);
            if (fields == null || fields.Length == 0)
                validationResult.ReferencedFields.Add("");
            else
                foreach (string defaultField in fields)
                    validationResult.ReferencedFields.Add(defaultField);
        }
    }

    private void AddOperation(QueryValidationResult info, string? operation, string? field)
    {
        if (String.IsNullOrEmpty(operation))
            return;

        info.AddOperation(operation, field);
    }

    public override async Task<IQueryNode?> AcceptAsync(IQueryNode node, IQueryVisitorContext context)
    {
        var validationResult = context.GetValidationResult();
        validationResult.ClauseCount = 0;
        await node.AcceptAsync(this, context).AnyContext();
        validationResult.QueryType = context.QueryType;
        await ApplyQueryRestrictions(context).AnyContext();

        // Null stops the visitor chain, so later visitors never process a query that is too large.
        return HasTooManyClauses(context) ? null : node;
    }

    private static bool HasTooManyClauses(IQueryVisitorContext context)
    {
        int allowedMaxClauseCount = context.GetValidationOptions().AllowedMaxClauseCount;
        return allowedMaxClauseCount > 0 && context.GetValidationResult().ClauseCount > allowedMaxClauseCount;
    }

    internal async Task ApplyQueryRestrictions(IQueryVisitorContext context)
    {
        var options = context.GetValidationOptions();
        var result = context.GetValidationResult();

        if (options.RestrictedFields.Count > 0 && result.ReferencedFields.Count > 0)
        {
            var fieldResolver = context.GetFieldResolver();
            var restrictedFields = new List<string>();
            foreach (string field in options.RestrictedFields)
            {
                string? resolvedField = fieldResolver is null ? field : await fieldResolver(field, context).AnyContext();
                if (result.ReferencedFields.Any(f => !String.IsNullOrEmpty(f) && (resolvedField?.Equals(f) is true || field.Equals(f))))
                    restrictedFields.Add(field);
            }
            if (restrictedFields.Count > 0)
                context.AddValidationError($"Query uses field(s) ({String.Join(",", restrictedFields)}) that are restricted from use.");
        }

        if (options.AllowedFields.Count > 0 && result.ReferencedFields.Count > 0)
        {
            var nonAllowedFields = new List<string>();
            foreach (string field in result.ReferencedFields)
            {
                if (String.IsNullOrWhiteSpace(field))
                    continue;

                if (!options.AllowedFields.Contains(field, StringComparer.OrdinalIgnoreCase))
                    nonAllowedFields.Add(field);
            }
            if (nonAllowedFields.Count > 0)
                context.AddValidationError($"Query uses field(s) ({String.Join(",", nonAllowedFields)}) that are not allowed to be used.");
        }

        if (options.AllowedOperations.Count > 0)
        {
            var nonAllowedOperations = result.Operations.Where(f => !options.AllowedOperations.Contains(f.Key)).ToArray();
            if (nonAllowedOperations.Length > 0)
                context.AddValidationError($"Query uses aggregation operations ({String.Join(",", nonAllowedOperations)}) that are not allowed to be used.");
        }

        if (options.RestrictedOperations.Count > 0)
        {
            var restrictedOperations = result.Operations.Where(f => options.RestrictedOperations.Contains(f.Key)).ToArray();
            if (restrictedOperations.Length > 0)
                context.AddValidationError($"Query uses aggregation operations ({String.Join(",", restrictedOperations)}) that are restricted from use.");
        }

        if (!options.AllowUnresolvedFields && result.UnresolvedFields.Count > 0)
            context.AddValidationError($"Query uses field(s) ({String.Join(",", result.UnresolvedFields)}) that can't be resolved.");

        if (!options.AllowUnresolvedIncludes && result.UnresolvedIncludes.Count > 0)
            context.AddValidationError($"Query uses includes(s) ({String.Join(",", result.UnresolvedIncludes)}) that can't be resolved.");

        if (HasTooManyClauses(context))
            context.AddValidationError($"Query has a clause count greater than the allowed maximum {options.AllowedMaxClauseCount}.");

        if (options.AllowedMaxNodeDepth > 0 && result.MaxNodeDepth > options.AllowedMaxNodeDepth)
            context.AddValidationError($"Query has a node depth {result.MaxNodeDepth} greater than the allowed maximum {options.AllowedMaxNodeDepth}.");

        if (options.ShouldThrow && !result.IsValid)
            throw new QueryValidationException($"Invalid query: {result.Message}", result);
    }

    public static async Task<QueryValidationResult> RunAsync(IQueryNode node, IQueryVisitorContextWithValidation? context = null)
    {
        context ??= new QueryVisitorContext();

        var visitor = new ChainedQueryVisitor();
        if (context.QueryType == QueryTypes.Aggregation)
            visitor.AddVisitor(new AssignOperationTypeVisitor());
        if (context.QueryType == QueryTypes.Sort)
            visitor.AddVisitor(new TermToFieldVisitor());
        visitor.AddVisitor(new ValidationVisitor());

        await visitor.AcceptAsync(node, context).AnyContext();
        return context.GetValidationResult();
    }

    public static QueryValidationResult Run(IQueryNode node, IQueryVisitorContextWithValidation? context = null)
    {
        return RunAsync(node, context).GetAwaiter().GetResult();
    }

    public static async Task<QueryValidationResult> RunAsync(IQueryNode node, QueryValidationOptions options, IQueryVisitorContextWithValidation? context = null)
    {
        context ??= new QueryVisitorContext();

        if (options != null)
            context.SetValidationOptions(options);

        await new ValidationVisitor().AcceptAsync(node, context).AnyContext();
        var validationResult = context.GetValidationResult();
        return validationResult;
    }

    public static Task<QueryValidationResult> RunAsync(IQueryNode node, IEnumerable<string> allowedFields, IQueryVisitorContextWithValidation? context = null)
    {
        var options = new QueryValidationOptions();
        foreach (string field in allowedFields)
            options.AllowedFields.Add(field);
        return RunAsync(node, options, context);
    }

    public static QueryValidationResult Run(IQueryNode node, IEnumerable<string> allowedFields, IQueryVisitorContextWithValidation? context = null)
    {
        return RunAsync(node, allowedFields, context).GetAwaiter().GetResult();
    }
}
