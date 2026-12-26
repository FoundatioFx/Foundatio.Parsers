using System;
using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Text;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Pegasus.Common;

namespace Foundatio.Parsers.LuceneQueries.Tests.Reference;

public delegate IQueryNode? ParseWithLexicalElements(out IList<LexicalElement> lexicalElements);

/// <summary>
/// Writes down what a caller gets from one parse: the tree with every property of every node and its parent links,
/// or the error with its type, message and position. Two parsers agree on a query when the two texts are equal.
/// </summary>
public static class ParseDescriber
{
    private static readonly ConcurrentDictionary<Type, PropertyInfo[]> s_properties = new();

    public static string Describe(string? query, Func<IQueryNode?> parse)
    {
        var builder = new StringBuilder();
        try
        {
            AppendNode(builder, parse(), parent: null);
        }
        catch (Exception ex)
        {
            AppendError(builder.Clear(), ex, query);
        }

        return builder.ToString();
    }

    public static string Describe(string? query, ParseWithLexicalElements parse)
    {
        var builder = new StringBuilder();
        try
        {
            AppendNode(builder, parse(out var lexicalElements), parent: null);
            builder.Append(" lexical elements:");
            foreach (var element in lexicalElements)
            {
                builder.Append(' ').Append(element.Name).Append('[');
                AppendCursor(builder, element.StartCursor, query);
                builder.Append(" to ");
                AppendCursor(builder, element.EndCursor, query);
                builder.Append(']');
            }
        }
        catch (Exception ex)
        {
            AppendError(builder.Clear(), ex, query);
        }

        return builder.ToString();
    }

    private static void AppendNode(StringBuilder builder, IQueryNode? node, IQueryNode? parent)
    {
        if (node is null)
            return;

        builder.Append(node.GetType().Name).Append('{');
        if (!ReferenceEquals(node.Parent, parent))
            builder.Append("Parent is not the node that holds it;");

        foreach (var property in s_properties.GetOrAdd(node.GetType(), GetDescribedProperties))
        {
            object? value = property.GetValue(node);
            if (value is null or ICollection { Count: 0 })
                continue;

            builder.Append(property.Name).Append('=').Append(value).Append(';');
        }

        if (node is GroupNode group)
        {
            AppendNode(builder.Append(" Left:"), group.Left, group);
            AppendNode(builder.Append(" Right:"), group.Right, group);
        }

        builder.Append('}');
    }

    private static PropertyInfo[] GetDescribedProperties(Type type)
    {
        return type.GetProperties()
            .Where(property => property.GetIndexParameters().Length is 0)
            .Where(property => property.Name is not (nameof(IQueryNode.Parent) or nameof(IQueryNode.Children) or nameof(GroupNode.Left) or nameof(GroupNode.Right)))
            .OrderBy(property => property.Name, StringComparer.Ordinal)
            .ToArray();
    }

    private static void AppendError(StringBuilder builder, Exception exception, string? query)
    {
        builder.Append(exception.GetType().FullName).Append(": ").Append(exception.Message);
        if (exception.InnerException is { } inner)
            builder.Append(" (inner ").Append(inner.GetType().FullName).Append(')');

        if (exception.Data["cursor"] is not Cursor cursor)
            return;

        builder.Append(" at ");
        AppendCursor(builder, cursor, query);
    }

    private static void AppendCursor(StringBuilder builder, Cursor cursor, string? query)
    {
        builder.Append(cursor.Location).Append(" (line ").Append(cursor.Line).Append(", column ").Append(cursor.Column).Append(')');
        if (cursor.FileName is not null)
            builder.Append(" in ").Append(cursor.FileName);

        if (!String.Equals(cursor.Subject, query, StringComparison.Ordinal))
            builder.Append(" of another text");
    }
}
