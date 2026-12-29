using System;
using System.Collections.Generic;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Foundatio.Parsers.LuceneQueries.Visitors;

namespace Foundatio.Parsers.LuceneQueries.Extensions;

public static class QueryNodeExtensions
{
    public static T ReplaceSelf<T>(this IQueryNode node, T newValue) where T : class, IQueryNode
    {
        var parent = node.Parent as GroupNode ?? new GroupNode();

        if (parent.Left == node)
            parent.Left = newValue;
        else if (parent.Right == node)
            parent.Right = newValue;

        return newValue;
    }

    public static void RemoveSelf(this IQueryNode node)
    {
        if (node.Parent is not GroupNode parent)
            return;

        if (parent.Left == node)
            parent.Left = null;
        else if (parent.Right == node)
            parent.Right = null;
    }

    /// <summary>
    /// Determines whether the node is negated by the <c>NOT</c> keyword or by a <c>-</c> or <c>!</c> prefix operator.
    /// The parser stores the <c>NOT</c> keyword in <see cref="IFieldQueryNode.IsNegated"/> and the <c>-</c> and <c>!</c>
    /// operators in <see cref="IFieldQueryNode.Prefix"/>, so neither property alone is a complete negation check.
    /// </summary>
    public static bool IsExcluded(this IQueryNode node)
    {
        if (node == null)
            return false;

        if (node is IFieldQueryNode fieldNode)
            return fieldNode.IsNegated is true || (!String.IsNullOrEmpty(fieldNode.Prefix) && fieldNode.Prefix is "-" or "!");

        return false;
    }

    /// <summary>
    /// Determines whether the node is marked as required by the <c>+</c> prefix operator.
    /// </summary>
    public static bool IsRequired(this IFieldQueryNode node)
    {
        if (node == null)
            return false;

        return !String.IsNullOrEmpty(node.Prefix) && node.Prefix is "+";
    }

    /// <summary>
    /// Determines whether the node is negated. Equivalent to <see cref="IsExcluded(IQueryNode)"/>.
    /// </summary>
    [Obsolete("Use IsExcluded() instead; this method is easily confused with the IsNegated property, which only reflects the NOT keyword and not the - and ! prefix operators.")]
    public static bool IsNegated(this IFieldQueryNode node)
    {
        return node.IsExcluded();
    }

    public static IQueryNode InvertNegation(this IQueryNode node)
    {
        if (node is GroupNode groupNode)
        {
            if (groupNode.Right == null && groupNode.Left is TermNode leftNode && leftNode.IsExcluded())
            {
                // single negated left term node
                groupNode.Left = leftNode.InvertNegation();
                if (leftNode.IsExcluded())
                    groupNode.HasParens = true;
            }
            else if (groupNode.Left == null && groupNode.Right is TermNode rightNode && rightNode.IsExcluded())
            {
                // single negated right term node
                groupNode.Right = rightNode.InvertNegation();
                if (rightNode.IsExcluded())
                    groupNode.HasParens = true;
            }
            else if (groupNode.IsNegated.HasValue && groupNode.IsNegated.Value)
            {
                groupNode.IsNegated = null;
            }
            else
            {
                groupNode.IsNegated = true;
                if (groupNode.Left != null && groupNode.Right != null)
                    groupNode.HasParens = true;
                if ((groupNode.Left is GroupNode leftGroup && !leftGroup.HasParens) || (groupNode.Right is GroupNode rightGroup && !rightGroup.HasParens))
                    groupNode.HasParens = true;
                groupNode = groupNode.WrapWithParens();
            }

            return groupNode;
        }

        if (node is IFieldQueryNode fieldNode)
        {
            if (fieldNode.IsNegated.HasValue && fieldNode.IsNegated.Value)
            {
                fieldNode.IsNegated = null;
            }
            else if (!String.IsNullOrEmpty(fieldNode.Prefix) && fieldNode.Prefix is "-" or "!")
            {
                fieldNode.Prefix = null;
            }
            else
            {
                fieldNode.IsNegated = true;
                node = node.WrapWithParens();
            }
        }

        return node;
    }

    public static GroupNode WrapWithParens(this IQueryNode node)
    {
        return node.ReplaceSelf(new GroupNode
        {
            Left = node.Clone(),
            HasParens = true
        });
    }

    /// <summary>
    /// Determines whether the node is excluded locally or by its nearest enclosing parenthesized group,
    /// falling back to the root group when no enclosing parenthesized group exists.
    /// Returns <c>false</c> for a null node or when the node is marked as required by the <c>+</c> prefix.
    /// </summary>
    /// <remarks>
    /// The ancestor search starts at the node's parent and skips non-parenthesized intermediate groups.
    /// Only the first parenthesized group or root group is inspected, not the ancestors beyond it.
    /// Thus <c>NOT (a:(b:(c)))</c> reports <c>true</c> for the <c>a:(...)</c> group but <c>false</c> for
    /// the nested <c>b:(...)</c> group, whose nearest enclosing group is <c>a:(...)</c> and is not excluded.
    /// A node without a parent is checked only for its own exclusion, subject to the <c>+</c> override.
    /// <para>
    /// Node and group exclusions are combined with logical OR, not negation parity: an excluded node
    /// inside an excluded group still reports <c>true</c>. Only the node's own <c>+</c> prefix overrides
    /// exclusion; a <c>+</c> on an ancestor does not override the node's result.
    /// </para>
    /// <para>
    /// This reports a node's syntactic negation context, not its effective negation. In
    /// <c>NOT (status:active AND region:us)</c> the <c>status:active</c> term reports <c>true</c>, yet the
    /// query only excludes records matching both terms, so an active record outside the US still matches.
    /// Use this for node-local and immediate-group negation, such as choosing a sort direction, rather
    /// than as a general-purpose negation check.
    /// </para>
    /// </remarks>
    public static bool IsNodeOrGroupNegated(this IFieldQueryNode node)
    {
        if (node is null || node.IsRequired())
            return false;

        return node.IsExcluded() || node.Parent?.GetGroupNode()?.IsExcluded() is true;
    }

    public static GroupNode? GetRootNode(this IQueryNode node)
    {
        if (node == null)
            return null;

        var current = node;
        do
        {
            if (current.Parent == null)
                return current as GroupNode;

            current = current.Parent;
        } while (current != null);

        return null;
    }

    public static GroupNode? GetGroupNode(this IQueryNode node, bool onlyParensOrRoot = true)
    {
        if (node == null)
            return null;

        var current = node;
        do
        {
            if (current is GroupNode groupNode && (!onlyParensOrRoot || groupNode.HasParens || groupNode.Parent == null))
                return groupNode;

            current = current.Parent;
        } while (current != null);

        return null;
    }

    private const string TimeZoneKey = "@TimeZone";
    public static string? GetTimeZone(this IFieldQueryNode node, string? defaultTimeZone = null)
    {
        if (!node.Data.TryGetValue(TimeZoneKey, out object? value))
            return defaultTimeZone;

        return value as string;
    }

    public static void SetTimeZone(this IFieldQueryNode node, string timeZone)
    {
        node.Data[TimeZoneKey] = timeZone;
    }

    private const string OriginalFieldKey = "@OriginalField";
    public static string? GetOriginalField(this IFieldQueryNode node)
    {
        if (!node.Data.TryGetValue(OriginalFieldKey, out object? value))
            return node.Field;

        return value as string;
    }

    public static void SetOriginalField(this IFieldQueryNode node, string field)
    {
        node.Data[OriginalFieldKey] = field;
    }

    private const string OperationTypeKey = "@OperationType";
    public static bool HasOperationType(this IQueryNode node)
    {
        return node.Data.ContainsKey(OperationTypeKey);
    }

    public static string? GetOperationType(this IQueryNode node)
    {
        if (!node.Data.TryGetValue(OperationTypeKey, out object? value))
            return null;

        return (string?)value;
    }

    public static void SetOperationType(this IQueryNode node, string? operationType)
    {
        if (operationType is null)
            node.Data.Remove(OperationTypeKey);
        else
            node.Data[OperationTypeKey] = operationType;
    }

    private const string OperationTypeVisitorKey = "@OperationTypeVisitor";
    internal static AssignOperationTypeVisitor? GetOperationTypeVisitor(this TermNode node)
    {
        return node.Data.TryGetValue(OperationTypeVisitorKey, out object? value) ? value as AssignOperationTypeVisitor : null;
    }

    internal static void SetOperationTypeVisitor(this TermNode node, AssignOperationTypeVisitor visitor)
    {
        node.Data[OperationTypeVisitorKey] = visitor;
    }

    private const string ValidatedKey = "@Validated";
    internal static bool IsValidated(this TermNode node)
    {
        return node.Data.ContainsKey(ValidatedKey);
    }

    internal static void SetValidated(this TermNode node)
    {
        node.Data[ValidatedKey] = true;
    }

    public static string[]? GetDefaultFields(this IQueryNode node, string[]? rootDefaultFields)
    {
        var scopedNode = GetGroupNode(node);
        return !String.IsNullOrEmpty(scopedNode?.Field) ? [scopedNode!.Field!] : rootDefaultFields;
    }

    public static GroupOperator GetOperator(this IQueryNode node, IQueryVisitorContext? context)
    {
        var defaultOperator = GroupOperator.And;
        if (context != null && context.DefaultOperator != GroupOperator.Default)
            defaultOperator = context.DefaultOperator;

        var groupNode = node as GroupNode ?? node.Parent as GroupNode;

        if (groupNode == null)
            return defaultOperator;

        return groupNode.Operator switch
        {
            GroupOperator.And => GroupOperator.And,
            GroupOperator.Or => GroupOperator.Or,
            _ => defaultOperator,
        };
    }

    private const string ReferencedFieldsKey = "@ReferencedFields";
    private const string CurrentGroupReferencedFieldsKey = "@CurrentGroupReferencedFields";
    public static ISet<string> GetReferencedFields<T>(this T node, IQueryVisitorContext? context = null, bool currentGroupOnly = false) where T : IQueryNode
    {
        if (!currentGroupOnly && node.Data.TryGetValue(ReferencedFieldsKey, out object? allFieldsObject) && allFieldsObject is ISet<string> allFields)
            return allFields;

        if (currentGroupOnly && node.Data.TryGetValue(CurrentGroupReferencedFieldsKey, out object? immediateFieldsObject) && immediateFieldsObject is ISet<string> immediateFields)
            return immediateFields;

        var fields = new HashSet<string>();
        GatherReferencedFields(context, node, fields, 0, currentGroupOnly ? 0 : -1);

        if (!currentGroupOnly)
            node.Data[ReferencedFieldsKey] = fields;

        if (currentGroupOnly)
            node.Data[CurrentGroupReferencedFieldsKey] = fields;

        return fields;
    }

    private static void GatherReferencedFields(IQueryVisitorContext? context, IQueryNode node, HashSet<string> fields, int currentGroupDepth, int maxGroupDepth)
    {
        if (maxGroupDepth >= 0 && currentGroupDepth >= 0 && currentGroupDepth > maxGroupDepth)
            return;

        if (node is IFieldQueryNode fieldNode)
        {
            if (fieldNode.Field != null)
            {
                fields.Add(fieldNode.Field);
            }
            else if (fieldNode is not GroupNode)
            {
                string[]? defaultFields = node.GetDefaultFields(context?.DefaultFields);
                if (defaultFields == null || defaultFields.Length == 0)
                    fields.Add("");
                else
                    foreach (string defaultField in defaultFields)
                        fields.Add(defaultField);
            }
        }

        if (node is GroupNode groupNode)
        {
            if (groupNode.HasParens)
                currentGroupDepth++;

            if (groupNode.Left != null)
                GatherReferencedFields(context, groupNode.Left, fields, currentGroupDepth, maxGroupDepth);

            if (groupNode.Right != null)
                GatherReferencedFields(context, groupNode.Right, fields, currentGroupDepth, maxGroupDepth);
        }
    }
}
