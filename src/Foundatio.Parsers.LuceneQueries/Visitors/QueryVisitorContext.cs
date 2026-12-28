using System.Collections.Generic;
using Foundatio.Parsers.LuceneQueries.Extensions;
using Foundatio.Parsers.LuceneQueries.Nodes;

namespace Foundatio.Parsers.LuceneQueries.Visitors;

public class QueryVisitorContext : IQueryVisitorContext, IQueryVisitorContextWithFieldResolver, IQueryVisitorContextWithIncludeResolver, IQueryVisitorContextWithValidation
{
    public GroupOperator DefaultOperator { get; set; } = GroupOperator.And;
    public string[]? DefaultFields { get; set; }
    public string QueryType { get; set; } = QueryTypes.Query;
    public IDictionary<string, object> Data { get; } = new Dictionary<string, object>();
    public QueryFieldResolver? FieldResolver { get; set; }
    public IncludeResolver? IncludeResolver { get; set; }
    public QueryValidationOptions? ValidationOptions { get; set; }
    public QueryValidationResult? ValidationResult { get; set; }

    private GroupNode? _currentGroup;
    private GroupNode? _currentScope;

    internal bool HasCurrentGroup => _currentGroup is not null;

    /// <summary>
    /// Remembers the scope of the group whose children are visited next. A term in a long list can be thousands of groups
    /// below its scope, so searching for it again for every term would make long lists slow.
    /// </summary>
    internal void SetCurrentGroup(GroupNode group, GroupNode? scope)
    {
        _currentGroup = group;
        _currentScope = scope;
    }

    internal void ClearCurrentGroup()
    {
        _currentGroup = null;
        _currentScope = null;
    }

    /// <summary>Gets the closest group that has parentheses or is the root, like <see cref="QueryNodeExtensions.GetGroupNode"/>.</summary>
    internal GroupNode? GetScope(IQueryNode node)
    {
        if (node is GroupNode { HasParens: true } || node.Parent is null)
            return node as GroupNode;

        if (node.Parent is GroupNode { HasParens: true } parent)
            return parent;

        bool isKnown = node.Parent == _currentGroup && (_currentScope is { HasParens: true } or { Parent: null });
        return isKnown ? _currentScope : node.GetGroupNode();
    }
}
