using System;
using System.Collections.Generic;
using System.ComponentModel.DataAnnotations;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Linq;
using System.Text;
using Foundatio.Parsers.LuceneQueries.Extensions;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Foundatio.Parsers.SqlQueries.Visitors;

namespace Foundatio.Parsers.SqlQueries.Extensions;

public static class SqlNodeExtensions
{
    // Dynamic LINQ and EF Core recurse over the predicate on the caller's stack, where an overflow ends the process.
    // On a 1 MB stack that starts at about 200 levels.
    private const int MaxDepth = 100;

    // Each clause in a list adds a level. Longer lists are grouped in balanced parentheses, which adds only a few.
    private const int MaxUngroupedDepth = 50;

    public static string ToDynamicLinqString(this GroupNode node, ISqlQueryVisitorContext context)
    {
        return ToDynamicLinqString(node, context, 0);
    }

    private static string ToDynamicLinqString(GroupNode node, ISqlQueryVisitorContext context, int depth)
    {
        // support overriding the generated query
        if (node.TryGetQuery(out string? query))
            return query;

        if (node.Left == null && node.Right == null)
            return String.Empty;

        if (depth > MaxDepth)
            throw new ValidationException($"Invalid query: Query is nested too deeply for SQL. The maximum depth is {MaxDepth}.");

        var defaultOperator = context.DefaultOperator;

        var builder = new StringBuilder();
        var op = node.Operator != GroupOperator.Default ? node.Operator : defaultOperator;
        var operands = GetOperands(node, op, context);
        bool hasRequiredOperands = op == GroupOperator.Or
            && operands.Any(HasRequiredClause);

        if (hasRequiredOperands)
        {
            operands = operands
                .Where(n => HasRequiredClause(n) || HasProhibitedClause(n))
                .ToList();
            op = GroupOperator.And;
        }

        if (node.IsExcluded())
            builder.Append("NOT ");
        else if (!node.IsRequired())
            builder.Append(node.Prefix);

        if (!String.IsNullOrEmpty(node.Field))
            builder.Append(node.Field).Append(':');

        if (node.HasParens)
            builder.Append("(");

        AppendOperands(operands, op);

        if (node.HasParens)
            builder.Append(")");

        if (node.Proximity != null)
            builder.Append("~" + node.Proximity);

        if (node.Boost != null)
            builder.Append("^" + node.Boost);

        return builder.ToString();

        void AppendOperands(IReadOnlyList<IQueryNode> nodes, GroupOperator joinOperator)
        {
            // Splitting three operands or fewer doesn't make the list any shallower.
            bool isBalanced = nodes.Count > 3 && depth + nodes.Count > MaxUngroupedDepth;
            for (int i = 0; i < nodes.Count; i++)
            {
                if (i > 0)
                    builder.Append(joinOperator == GroupOperator.Or ? " OR " : " AND ");

                // Without balanced parentheses the first operands are the deepest.
                var (opening, closing, levels) = isBalanced ? GetBalancedParens(i, nodes.Count) : (0, 0, Math.Max(1, nodes.Count - Math.Max(1, i)));

                // A custom query can contain an OR, and the balanced parentheses would bind part of it to other operands.
                if (isBalanced && nodes[i].TryGetQuery(out _))
                {
                    opening++;
                    closing++;
                }

                builder.Append('(', opening);

                if (nodes[i] is GroupNode groupNode)
                {
                    bool requiresParens = !groupNode.HasParens
                        && joinOperator == GroupOperator.And
                        && groupNode.GetOperator(context) == GroupOperator.Or
                        && !HasRequiredClause(groupNode);

                    if (requiresParens)
                        builder.Append("(");

                    builder.Append(ToDynamicLinqString(groupNode, context, depth + levels));

                    if (requiresParens)
                        builder.Append(")");
                }
                else
                {
                    builder.Append(nodes[i].ToDynamicLinqString(context));
                }

                builder.Append(')', closing);
            }
        }
    }

    public static string ToDynamicLinqString(this ExistsNode node, ISqlQueryVisitorContext context)
    {
        if (String.IsNullOrEmpty(node.Field))
            context.AddValidationError("Field is required for exists node queries.");

        // support overriding the generated query
        if (node.TryGetQuery(out string? query))
            return query;

        var field = GetFieldInfo(context.Fields, node.Field);
        var (fieldPrefix, fieldSuffix) = field.GetFieldPrefixAndSuffix();

        var builder = new StringBuilder();
        bool isExcluded = node.IsExcluded();
        bool negateExpression = isExcluded && !String.IsNullOrEmpty(fieldSuffix);

        if (negateExpression)
            builder.Append("!(");

        builder.Append(fieldPrefix);
        builder.Append(field.Name);
        if (!isExcluded || negateExpression)
            builder.Append(" != null");
        else
            builder.Append(" == null");
        builder.Append(fieldSuffix);

        if (negateExpression)
            builder.Append(")");

        return builder.ToString();
    }

    public static string ToDynamicLinqString(this MissingNode node, ISqlQueryVisitorContext context)
    {
        if (String.IsNullOrEmpty(node.Field))
            context.AddValidationError("Field is required for missing node queries.");

        // support overriding the generated query
        if (node.TryGetQuery(out string? query))
            return node.IsExcluded() ? $"!({query})" : query;

        var field = GetFieldInfo(context.Fields, node.Field);
        var (fieldPrefix, fieldSuffix) = field.GetFieldPrefixAndSuffix();

        var builder = new StringBuilder();
        bool isExcluded = node.IsExcluded();
        bool negateExpression = !isExcluded && !String.IsNullOrEmpty(fieldSuffix);

        if (negateExpression)
            builder.Append("!(");

        builder.Append(fieldPrefix);
        builder.Append(field.Name);
        if (isExcluded || negateExpression)
            builder.Append(" != null");
        else
            builder.Append(" == null");
        builder.Append(fieldSuffix);

        if (negateExpression)
            builder.Append(")");

        return builder.ToString();
    }

    public static string? ToDynamicLinqString(this TermNode node, ISqlQueryVisitorContext context)
    {
        if (node.Term is null)
            return null;

        // support overriding the generated query
        if (node.TryGetQuery(out string? query))
            return node.IsExcluded() ? $"!({query})" : query;

        var builder = new StringBuilder();
        bool isExcluded = node.IsExcluded();
        var wildcardKind = SqlWildcardPattern.GetKind(node);

        if (String.IsNullOrEmpty(node.Field))
        {
            if (context.DefaultFields == null || context.DefaultFields.Length == 0)
            {
                context.AddValidationError("Field or DefaultFields is required for term queries.");
                return String.Empty;
            }

            if (wildcardKind is SqlWildcardKind.Advanced)
            {
                builder.Append(isExcluded ? "!(" : "(");

                bool isFirstField = true;
                string likePattern = SqlWildcardPattern.GetLikePattern(node);
                foreach (string defaultFieldName in context.DefaultFields)
                {
                    if (!isFirstField)
                        builder.Append(" OR ");

                    var defaultField = GetFieldInfo(context.Fields, defaultFieldName);
                    AppendLike(builder, defaultField, likePattern);
                    isFirstField = false;
                }

                builder.Append(')');

                return builder.ToString();
            }

            string literalTerm = SqlWildcardPattern.GetLiteral(node, SqlWildcardKind.None);
            var fieldTerms = new Dictionary<EntityFieldInfo, SearchTerm>();
            foreach (string df in context.DefaultFields)
            {
                var fieldInfo = GetFieldInfo(context.Fields, df);
                if (!fieldTerms.TryGetValue(fieldInfo, out var searchTerm))
                {
                    searchTerm = new SearchTerm
                    {
                        FieldInfo = fieldInfo,
                        Term = literalTerm,
                        Operator = context.DefaultSearchOperator
                    };
                    fieldTerms[fieldInfo] = searchTerm;
                }

                context.SearchTokenizer?.Invoke(searchTerm);
                if (searchTerm.Tokens == null)
                    searchTerm.Tokens = [searchTerm.Term];
                else
                    searchTerm.Tokens = searchTerm.Tokens.Select(t => !String.IsNullOrWhiteSpace(t) ? t : "@__NOMATCH__").ToList();
            }

            fieldTerms.Where(f => f.Value.Tokens is { Count: > 0 }).ForEach((kvp, x) =>
            {
                if (x.IsFirst && isExcluded)
                    builder.Append("!");

                builder.Append(x.IsFirst ? "(" : " OR ");

                var searchTerm = kvp.Value;
                var tokens = kvp.Value.Tokens ?? [kvp.Value.Term];
                var (fieldPrefix, fieldSuffix) = kvp.Key.GetFieldPrefixAndSuffix();
                var (scopePrefix, argumentPrefix) = SplitFieldPrefix(kvp.Key, fieldPrefix);

                if (searchTerm.Operator == SqlSearchOperator.Equals)
                {
                    builder.Append(scopePrefix);
                    builder.Append(argumentPrefix);
                    builder.Append(kvp.Key.Name);
                    builder.Append(" in (");
                    for (int i = 0; i < tokens.Count; i++)
                    {
                        if (i > 0)
                            builder.Append(", ");

                        AppendField(builder, kvp.Key, tokens[i], context);
                    }
                    builder.Append(")");
                    builder.Append(fieldSuffix);
                }
                else if (searchTerm.Operator == SqlSearchOperator.Contains)
                {
                    tokens.ForEach((token, i) =>
                    {
                        var (opening, closing, _) = tokens.Count > MaxUngroupedDepth ? GetBalancedParens(i.Index, tokens.Count) : (0, 0, 0);
                        builder.Append(i.IsFirst ? "(" : " OR ");
                        builder.Append('(', opening);

                        builder.Append(scopePrefix);

                        if (context.FullTextFields?.Contains(kvp.Key.FullName, StringComparer.OrdinalIgnoreCase) is true)
                        {
                            builder.Append("FTS.Contains(");
                            builder.Append(argumentPrefix);
                            builder.Append(kvp.Key.Name);
                            builder.Append(", ");
                            AppendField(builder, kvp.Key, $"\"*{token}*\"", context);
                            builder.Append(")");
                        }
                        else
                        {
                            builder.Append(argumentPrefix);
                            builder.Append(kvp.Key.Name);
                            builder.Append(".Contains(");
                            AppendField(builder, kvp.Key, token, context);
                            builder.Append(")");
                        }

                        builder.Append(fieldSuffix);
                        builder.Append(')', closing);
                        if (i.IsLast)
                            builder.Append(")");
                    });
                }
                else if (searchTerm.Operator == SqlSearchOperator.StartsWith)
                {
                    tokens.ForEach((token, i) =>
                    {
                        var (opening, closing, _) = tokens.Count > MaxUngroupedDepth ? GetBalancedParens(i.Index, tokens.Count) : (0, 0, 0);
                        builder.Append(i.IsFirst ? "(" : " OR ");
                        builder.Append('(', opening);
                        builder.Append(scopePrefix);

                        if (context.FullTextFields?.Contains(kvp.Key.FullName, StringComparer.OrdinalIgnoreCase) is true)
                        {
                            builder.Append("FTS.Contains(");
                            builder.Append(argumentPrefix);
                            builder.Append(kvp.Key.Name);
                            builder.Append(", ");
                            AppendField(builder, kvp.Key, $"\"{token}*\"", context);
                            builder.Append(")");
                        }
                        else
                        {
                            builder.Append(argumentPrefix);
                            builder.Append(kvp.Key.Name);
                            builder.Append(".StartsWith(");
                            AppendField(builder, kvp.Key, token, context);
                            builder.Append(")");
                        }

                        builder.Append(fieldSuffix);
                        builder.Append(')', closing);
                        if (i.IsLast)
                            builder.Append(")");
                    });
                }

                if (x.IsLast)
                    builder.Append(")");
            });

            return builder.ToString();
        }

        var field = GetFieldInfo(context.Fields, node.Field);
        if (wildcardKind is SqlWildcardKind.Advanced)
        {
            if (isExcluded)
                builder.Append("!(");

            AppendLike(builder, field, SqlWildcardPattern.GetLikePattern(node));

            if (isExcluded)
                builder.Append(")");

            return builder.ToString();
        }

        var (fieldPrefix, fieldSuffix) = field.GetFieldPrefixAndSuffix();
        var (scopePrefix, argumentPrefix) = SplitFieldPrefix(field, fieldPrefix);
        var searchOperator = wildcardKind switch
        {
            SqlWildcardKind.Prefix => SqlSearchOperator.StartsWith,
            SqlWildcardKind.Contains => SqlSearchOperator.Contains,
            _ => SqlSearchOperator.Equals
        };

        if (isExcluded)
            builder.Append("!(");

        if (searchOperator is SqlSearchOperator.Equals)
        {
            builder.Append(scopePrefix);
            builder.Append(argumentPrefix);
            builder.Append(field.Name);
            builder.Append(" = ");
            AppendField(builder, field, SqlWildcardPattern.GetLiteral(node, wildcardKind), context);
            builder.Append(fieldSuffix);
        }
        else if (searchOperator is SqlSearchOperator.Contains)
        {
            builder.Append(scopePrefix);

            if (context.FullTextFields?.Contains(field.FullName, StringComparer.OrdinalIgnoreCase) is true)
            {
                builder.Append("FTS.Contains(");
                builder.Append(argumentPrefix);
                builder.Append(field.Name);
                builder.Append(", ");
                AppendField(builder, field, node.Term, context);
                builder.Append(")");
            }
            else
            {
                builder.Append(argumentPrefix);
                builder.Append(field.Name);
                builder.Append(".Contains(");
                AppendField(builder, field, SqlWildcardPattern.GetLiteral(node, wildcardKind), context);
                builder.Append(")");
            }

            builder.Append(fieldSuffix);
        }
        else
        {
            builder.Append(scopePrefix);

            if (context.FullTextFields?.Contains(field.FullName, StringComparer.OrdinalIgnoreCase) is true)
            {
                builder.Append("FTS.Contains(");
                builder.Append(argumentPrefix);
                builder.Append(field.Name);
                builder.Append(", ");
                AppendField(builder, field, $"\"{SqlWildcardPattern.GetLiteral(node, wildcardKind)}*\"", context);
                builder.Append(")");
            }
            else
            {
                builder.Append(argumentPrefix);
                builder.Append(field.Name);
                builder.Append(".StartsWith(");
                AppendField(builder, field, SqlWildcardPattern.GetLiteral(node, wildcardKind), context);
                builder.Append(")");
            }

            builder.Append(fieldSuffix);
        }

        if (isExcluded)
            builder.Append(")");

        return builder.ToString();
    }

    public static string ToDynamicLinqString(this TermRangeNode node, ISqlQueryVisitorContext context)
    {
        if (String.IsNullOrEmpty(node.Field))
            context.AddValidationError("Field is required for term range queries.");
        if (!String.IsNullOrEmpty(node.Boost))
            context.AddValidationError("Boost is not supported for term range queries.");
        if (!String.IsNullOrEmpty(node.Proximity))
            context.AddValidationError("Proximity is not supported for term range queries.");

        // support overriding the generated query
        if (node.TryGetQuery(out string? query))
            return query;

        var field = GetFieldInfo(context.Fields, node.Field);
        if (!field.IsNumber && !field.IsDateOnly && !field.IsDate && !field.IsMoney)
            context.AddValidationError("Field must be a number, money or date for term range queries.");

        var (fieldPrefix, fieldSuffix) = field.GetFieldPrefixAndSuffix();
        var (scopePrefix, argumentPrefix) = SplitFieldPrefix(field, fieldPrefix);

        var builder = new StringBuilder();
        bool isExcluded = node.IsExcluded();
        bool shouldWrap = isExcluded || (node.Min != null && node.Max != null);

        if (isExcluded)
            builder.Append("!");

        if (shouldWrap)
            builder.Append("(");

        if (node.Min != null)
        {
            builder.Append(scopePrefix);
            builder.Append(argumentPrefix);
            builder.Append(field.Name);
            builder.Append(node.MinInclusive is true ? " >= " : " > ");
            AppendField(builder, field, node.Min, context);
            builder.Append(fieldSuffix);
        }

        if (node.Min != null && node.Max != null)
            builder.Append(" AND ");

        if (node.Max != null)
        {
            builder.Append(scopePrefix);
            builder.Append(argumentPrefix);
            builder.Append(field.Name);
            builder.Append(node.MaxInclusive is true ? " <= " : " < ");
            AppendField(builder, field, node.Max, context);
            builder.Append(fieldSuffix);
        }

        if (shouldWrap)
            builder.Append(")");

        return builder.ToString();
    }

    public static string? ToDynamicLinqString(this IQueryNode node, ISqlQueryVisitorContext context)
    {
        return node switch
        {
            GroupNode groupNode => groupNode.ToDynamicLinqString(context),
            ExistsNode existsNode => existsNode.ToDynamicLinqString(context),
            MissingNode missingNode => missingNode.ToDynamicLinqString(context),
            TermNode termNode => termNode.ToDynamicLinqString(context),
            TermRangeNode termRangeNode => termRangeNode.ToDynamicLinqString(context),
            _ => throw new NotSupportedException($"Node type {node.GetType().Name} is not supported.")
        };
    }

    public static EntityFieldInfo GetFieldInfo(List<EntityFieldInfo>? fields, string? field)
    {
        if (fields is null)
            return new EntityFieldInfo { Name = field, FullName = field };

        return fields.FirstOrDefault(f => String.Equals(f.FullName, field, StringComparison.OrdinalIgnoreCase)) ??
               new EntityFieldInfo { Name = field, FullName = field };
    }

    private static (string scopePrefix, string argumentPrefix) SplitFieldPrefix(EntityFieldInfo field, string fieldPrefix)
    {
        string navigationPrefix = field.GetNavigationPrefix();
        if (String.IsNullOrEmpty(navigationPrefix))
            return (fieldPrefix, String.Empty);

        if (!String.IsNullOrEmpty(fieldPrefix) && fieldPrefix.EndsWith(navigationPrefix, StringComparison.Ordinal))
            fieldPrefix = fieldPrefix.Substring(0, fieldPrefix.Length - navigationPrefix.Length);

        return (fieldPrefix, navigationPrefix);
    }

    private static bool HasRequiredClause(IQueryNode node)
    {
        return HasClause(node, static clause => clause is IFieldQueryNode fieldNode && fieldNode.IsRequired());
    }

    private static bool HasProhibitedClause(IQueryNode node)
    {
        return HasClause(node, static clause => clause.IsExcluded());
    }

    /// <summary>Checks a node and, when it is a group without parentheses, the clauses inside it.</summary>
    private static bool HasClause(IQueryNode root, Func<IQueryNode, bool> predicate)
    {
        var pending = new Stack<IQueryNode>();
        pending.Push(root);
        while (pending.TryPop(out var node))
        {
            if (predicate(node))
                return true;

            if (node is not GroupNode { HasParens: false } groupNode)
                continue;

            if (groupNode.Right is not null)
                pending.Push(groupNode.Right);
            if (groupNode.Left is not null)
                pending.Push(groupNode.Left);
        }

        return false;
    }

    private static List<IQueryNode> GetOperands(GroupNode node, GroupOperator op, ISqlQueryVisitorContext context)
    {
        var operands = new List<IQueryNode>();
        var pending = new Stack<IQueryNode>();
        PushChildren(node);
        while (pending.TryPop(out var operand))
        {
            if (operand is GroupNode groupNode
                && !groupNode.HasParens
                && String.IsNullOrEmpty(groupNode.Field)
                && String.IsNullOrEmpty(groupNode.Prefix)
                && groupNode.IsNegated is not true
                && String.IsNullOrEmpty(groupNode.Boost)
                && String.IsNullOrEmpty(groupNode.Proximity)
                && groupNode.GetQuery() is null
                && groupNode.GetOperator(context) == op)
            {
                PushChildren(groupNode);
                continue;
            }

            operands.Add(operand);
        }

        return operands;

        void PushChildren(GroupNode group)
        {
            // Push right first so operands keep their source order.
            if (group.Right is not null)
                pending.Push(group.Right);
            if (group.Left is not null)
                pending.Push(group.Left);
        }
    }

    /// <summary>
    /// Gets the parentheses to put before and after an operand so that the list splits in half at every level, and how
    /// many levels deep that puts the operand. AND and OR are associative, so this doesn't change what the predicate matches.
    /// </summary>
    private static (int Opening, int Closing, int Levels) GetBalancedParens(int index, int count)
    {
        int opening = 0;
        int closing = 0;
        int levels = 0;
        int start = 0;
        int end = count;
        while (end - start > 1)
        {
            // The list as a whole needs no parentheses.
            if (levels > 0 && index == start)
                opening++;
            if (levels > 0 && index == end - 1)
                closing++;

            int middle = start + (end - start) / 2;
            if (index < middle)
                end = middle;
            else
                start = middle;

            levels++;
        }

        return (opening, closing, levels);
    }

    private static void AppendField(StringBuilder builder, EntityFieldInfo field, string term, ISqlQueryVisitorContext context)
    {
        if (field == null)
            return;

        if (field.IsNumber || field.IsBoolean || field.IsMoney)
        {
            builder.Append(term);
        }
        else if (field is { IsDate: true })
        {
            term = term.Trim();

            if (term.StartsWith("now", StringComparison.OrdinalIgnoreCase))
            {
                builder.Append(context.DateTimeParser != null ? context.DateTimeParser("now") : "DateTime.UtcNow");

                if (term.Length == 3)
                    return;

                builder.Append(".");

                string method = term[^1..] switch
                {
                    "y" => "AddYears",
                    "M" => "AddMonths",
                    "w" => "AddDays",
                    "d" => "AddDays",
                    "h" => "AddHours",
                    "H" => "AddHours",
                    "m" => "AddMinutes",
                    "s" => "AddSeconds",
                    _ => throw new NotSupportedException("Invalid date operation.")
                };

                bool subtract = term.Substring(3, 1) == "-";

                builder.Append(method).Append("(").Append(subtract ? "-" : "").Append(GetDateMathAmount(term)).Append(")");
            }
            else
            {
                if (context.DateTimeParser != null)
                {
                    term = context.DateTimeParser(term);
                    builder.Append(term);
                }
                else
                {
                    builder.Append("DateTime.Parse(\"" + term + "\")");
                }
            }
        }
        else if (field is { IsDateOnly: true })
        {
            term = term.Trim();

            if (term.StartsWith("now", StringComparison.OrdinalIgnoreCase))
            {
                builder.Append(context.DateOnlyParser != null
                    ? context.DateOnlyParser("now")
                    : "DateOnly.FromDateTime(DateTime.UtcNow)");

                if (term.Length == 3)
                    return;

                builder.Append(".");

                string method = term[^1..] switch
                {
                    "y" => "AddYears",
                    "M" => "AddMonths",
                    "w" => "AddDays",
                    "d" => "AddDays",
                    _ => throw new NotSupportedException("Invalid date operation.")
                };

                bool subtract = term.Substring(3, 1) == "-";

                builder.Append(method).Append("(").Append(subtract ? "-" : "").Append(GetDateMathAmount(term)).Append(")");
            }
            else
            {
                if (context.DateOnlyParser != null)
                {
                    term = context.DateOnlyParser(term);
                    builder.Append(term);
                }
                else
                {
                    builder.Append("DateOnly.Parse(\"" + term + "\")");
                }
            }
        }
        else
            AppendStringLiteral(builder, term);
    }

    private static string GetDateMathAmount(string term)
    {
        string amount = term.Substring(4, term.Length - 5);
        if (term[^1] != 'w')
            return amount;

        long days = checked(Int64.Parse(amount, NumberStyles.None, CultureInfo.InvariantCulture) * 7);
        return days.ToString(CultureInfo.InvariantCulture);
    }

    private static void AppendLike(StringBuilder builder, EntityFieldInfo field, string pattern)
    {
        var (fieldPrefix, fieldSuffix) = field.GetFieldPrefixAndSuffix();
        var (scopePrefix, argumentPrefix) = SplitFieldPrefix(field, fieldPrefix);
        builder.Append(scopePrefix).Append("DbFunctionsExtensions.Like(EF.Functions, ").Append(argumentPrefix).Append(field.Name).Append(", ");
        AppendStringLiteral(builder, pattern);
        builder.Append(", ");
        AppendStringLiteral(builder, "\\");
        builder.Append(")").Append(fieldSuffix);
    }

    private static void AppendStringLiteral(StringBuilder builder, string value)
    {
        builder.Append('"');
        foreach (char character in value)
        {
            if (character is '\\' or '"')
                builder.Append('\\');
            builder.Append(character);
        }
        builder.Append('"');
    }

    private const string QueryKey = "Query";
    public static void SetQuery(this IQueryNode node, string query)
    {
        node.Data[QueryKey] = query;
    }

    public static string? GetQuery(this IQueryNode node)
    {
        return node.Data.TryGetValue(QueryKey, out object? query) ? query as string : null;
    }

    public static bool TryGetQuery(this IQueryNode node, [NotNullWhen(true)] out string? query)
    {
        if (node.Data.TryGetValue(QueryKey, out object? value) && value is string s)
        {
            query = s;
            return true;
        }

        query = null;
        return false;
    }

    public static void RemoveQuery(this IQueryNode node)
    {
        node.Data.Remove(QueryKey);
    }
}
