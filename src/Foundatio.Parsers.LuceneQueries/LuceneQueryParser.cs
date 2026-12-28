using System;
using System.Threading.Tasks;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Foundatio.Parsers.LuceneQueries.Visitors;
using Pegasus.Common.Tracing;

namespace Foundatio.Parsers.LuceneQueries;

public partial class LuceneQueryParser : IQueryParser
{
    public virtual Task<IQueryNode?> ParseAsync(string query, IQueryVisitorContext? context = null)
    {
        return Task.FromResult<IQueryNode?>(Parse(query));
    }

    /// <summary>
    /// Parses a query into a tree without running any visitors.
    /// </summary>
    /// <param name="query">The query to parse.</param>
    /// <returns>The root of the tree. An empty query gives a group without clauses.</returns>
    /// <exception cref="FormatException">The query is not valid. <c>Data["cursor"]</c> holds the position of the error.</exception>
    public GroupNode Parse(string query)
    {
        // A tracer follows the rules of the grammar, so it needs the generated parser.
        var result = Tracer == NullTracer.Instance ? LuceneQueryReader.Read(query) : null;

        return result ?? Parse(query, fileName: null);
    }

    public IQueryNode? Parse(string query, IQueryVisitorContext? context)
    {
        return ParseAsync(query, context).GetAwaiter().GetResult();
    }
}

/// <summary>
/// Defines a parser that converts query strings into an AST.
/// </summary>
public interface IQueryParser
{
    /// <summary>
    /// Parses a query string into an abstract syntax tree.
    /// </summary>
    /// <param name="query">The query string to parse.</param>
    /// <param name="context">Optional visitor context for parsing configuration.</param>
    /// <returns>
    /// The root node of the parsed query AST, or <c>null</c> if parsing failed.
    /// When <c>null</c> is returned, check the context's validation result for error details.
    /// Derived parsers (e.g., <c>ElasticQueryParser</c>) may return <c>null</c> when a
    /// <see cref="FormatException"/> occurs during visitor processing, recording the error
    /// in the validation result rather than throwing.
    /// </returns>
    Task<IQueryNode?> ParseAsync(string query, IQueryVisitorContext? context = null);
}
