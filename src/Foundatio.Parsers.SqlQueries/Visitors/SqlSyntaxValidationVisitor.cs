using System;
using System.Linq;
using System.Threading.Tasks;
using Foundatio.Parsers.LuceneQueries.Extensions;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Foundatio.Parsers.LuceneQueries.Visitors;
using Foundatio.Parsers.SqlQueries.Extensions;

namespace Foundatio.Parsers.SqlQueries.Visitors;

internal sealed class SqlSyntaxValidationVisitor : ChainableQueryVisitor
{
    public override async Task VisitAsync(GroupNode node, IQueryVisitorContext context)
    {
        if (node.Boost is not null)
            context.AddValidationError("Boost is not supported by SQL queries.");
        if (node.Proximity is not null)
            context.AddValidationError("Proximity is not supported by SQL queries.");

        await base.VisitAsync(node, context).AnyContext();
    }

    public override void Visit(TermNode node, IQueryVisitorContext context)
    {
        if (node.IsRegexTerm)
            context.AddValidationError("Regex is not supported by SQL queries.");
        if (node.Proximity is not null)
            context.AddValidationError(node.IsQuotedTerm
                ? "Phrase proximity is not supported by SQL queries."
                : "Fuzzy matching is not supported by SQL queries.");
        if (node.Boost is not null)
            context.AddValidationError("Boost is not supported by SQL queries.");
        if (String.IsNullOrEmpty(node.Field) && context.DefaultFields is not { Length: > 0 } && !HasQueryOverride(node))
            context.AddValidationError("Field or DefaultFields is required for term queries.");

        var wildcardKind = SqlWildcardPattern.GetKind(node);
        if (wildcardKind is SqlWildcardKind.None || context is not ISqlQueryVisitorContext sqlContext)
            return;

        if (!String.IsNullOrEmpty(node.Field))
        {
            ValidateField(node.Field, wildcardKind, sqlContext);
            return;
        }

        foreach (string fieldName in context.DefaultFields ?? [])
            ValidateField(fieldName, wildcardKind, sqlContext);
    }

    public override void Visit(TermRangeNode node, IQueryVisitorContext context)
    {
        if (node.Boost is not null)
            context.AddValidationError("Boost is not supported by SQL queries.");
        if (node.Proximity is not null)
            context.AddValidationError("Proximity is not supported by SQL queries.");
        if (String.IsNullOrEmpty(node.Field) && !HasQueryOverride(node))
            context.AddValidationError("Field is required for term range queries.");
    }

    private static bool HasQueryOverride(IQueryNode node)
    {
        for (IQueryNode? current = node; current is not null; current = current.Parent)
        {
            if (current.GetQuery() is not null)
                return true;
        }

        return false;
    }

    private static void ValidateField(string fieldName, SqlWildcardKind wildcardKind, ISqlQueryVisitorContext context)
    {
        var field = SqlNodeExtensions.GetFieldInfo(context.Fields, fieldName);
        if (field.IsString is false || (wildcardKind is SqlWildcardKind.Advanced && field.IsString is not true))
            context.AddValidationError($"Wildcard patterns require a mapped string field: {fieldName}.");
        else if (wildcardKind is SqlWildcardKind.Advanced
            && context.FullTextFields?.Contains(field.FullName, StringComparer.OrdinalIgnoreCase) is true)
            context.AddValidationError($"Advanced wildcard patterns are not supported on full-text fields: {fieldName}.");
    }
}
