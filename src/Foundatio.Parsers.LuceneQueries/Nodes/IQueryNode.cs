using System.Collections.Generic;
using System.Threading.Tasks;
using Foundatio.Parsers.LuceneQueries.Visitors;

namespace Foundatio.Parsers.LuceneQueries.Nodes;

/// <summary>
/// Represents a node in the parsed query abstract syntax tree (AST).
/// </summary>
/// <remarks>
/// All query elements (terms, groups, ranges) implement this interface.
/// Use <see cref="AcceptAsync"/> to traverse the tree with a visitor.
/// </remarks>
public interface IQueryNode
{
    /// <summary>
    /// The parent node in the AST, or null for the root node.
    /// </summary>
    IQueryNode? Parent { get; set; }

    /// <summary>
    /// The child nodes of this node.
    /// </summary>
    IEnumerable<IQueryNode> Children { get; }

    /// <summary>
    /// Extensible property bag for storing custom data during visitor traversal.
    /// </summary>
    IDictionary<string, object> Data { get; }

    /// <summary>
    /// Accepts a visitor for tree traversal using the visitor pattern.
    /// </summary>
    Task<IQueryNode?> AcceptAsync(IQueryNodeVisitor visitor, IQueryVisitorContext context);

    /// <summary>
    /// Returns the query string representation of this node.
    /// </summary>
    string ToString();

    /// <summary>
    /// Creates a deep copy of this node and its children.
    /// </summary>
    IQueryNode Clone();
}

/// <summary>
/// A query node that targets a specific field with optional negation.
/// </summary>
public interface IFieldQueryNode : IQueryNode
{
    /// <summary>
    /// Whether this node is negated by the <c>NOT</c> keyword. The <c>-</c> and <c>!</c> operators are stored in
    /// <see cref="Prefix"/> instead, so this property alone is not a complete negation check. Prefer the
    /// <c>IsExcluded()</c> extension method, which covers all three forms. Visitors that rewrite the query tree
    /// may also set this value.
    /// </summary>
    /// <remarks>
    /// Only <c>true</c> is significant. <c>null</c> and <c>false</c> render identically and every consumer tests for
    /// <c>true</c>, so which one a non-negated node receives (it varies by the kind of clause) carries no meaning. Always
    /// compare against <c>true</c> rather than treating this as a plain boolean, and never call <c>.Value</c>
    /// without checking <c>HasValue</c> first.
    /// </remarks>
    bool? IsNegated { get; set; }

    /// <summary>
    /// The verbatim prefix operator (<c>+</c>, <c>-</c>, or <c>!</c>) as written in the query, preserved so the
    /// original syntax round-trips. Prefer the <c>IsExcluded()</c> and <c>IsRequired()</c> extension methods over
    /// interpreting this value directly.
    /// </summary>
    string? Prefix { get; set; }

    /// <summary>
    /// The field name this query targets, or null for default field queries.
    /// </summary>
    string? Field { get; set; }

    /// <summary>
    /// The field name with escape sequences resolved.
    /// </summary>
    string? UnescapedField { get; }
}

/// <summary>
/// A field query node that supports Lucene boost and proximity operators.
/// </summary>
public interface IFieldQueryWithProximityAndBoostNode : IFieldQueryNode
{
    /// <summary>
    /// The boost factor (^) to increase or decrease relevance scoring.
    /// </summary>
    string? Boost { get; set; }

    /// <summary>
    /// The boost value with escape sequences resolved.
    /// </summary>
    string? UnescapedBoost { get; }

    /// <summary>
    /// The proximity/slop factor (~) for fuzzy or phrase proximity searches.
    /// </summary>
    /// <remarks>
    /// Non-null when the tilde (~) operator is present.
    /// For unquoted terms (e.g., <c>roam~2</c>), this carries the fuzzy search modifier.
    /// For quoted terms (e.g., <c>"jakarta apache"~10</c>), this indicates a phrase proximity search with word slop.
    /// An empty string means the bare tilde was used with no explicit value (e.g., <c>term~</c>).
    /// The AST preserves modifier text; supported values and omitted-value defaults are determined by the backend visitor.
    /// </remarks>
    string? Proximity { get; set; }

    /// <summary>
    /// The proximity value with escape sequences resolved.
    /// </summary>
    string? UnescapedProximity { get; }
}
