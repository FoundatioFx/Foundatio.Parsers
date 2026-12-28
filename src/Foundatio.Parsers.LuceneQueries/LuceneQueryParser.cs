using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Foundatio.Parsers.LuceneQueries.Visitors;
using Pegasus.Common;
using Pegasus.Common.Tracing;

namespace Foundatio.Parsers.LuceneQueries;

public partial class LuceneQueryParser : IQueryParser
{
    public virtual Task<IQueryNode?> ParseAsync(string query, IQueryVisitorContext? context = null)
    {
        try
        {
            // A tracer follows the rules of the grammar, so it needs the generated parser.
            var result = Tracer == NullTracer.Instance ? LuceneQueryReader.Read(query) : null;
            result ??= Parse(query);

            return Task.FromResult<IQueryNode?>(result);
        }
        catch (FormatException ex) when (ex.InnerException is InsufficientExecutionStackException)
        {
            // Visiting a long query can leave less stack than the parser needs for a single group.
            return StackGuard.RunOnNewStack(() => Task.FromResult<IQueryNode?>(Parse(query)));
        }
    }

    public IQueryNode? Parse(string query, IQueryVisitorContext? context)
    {
        return ParseAsync(query, context).GetAwaiter().GetResult();
    }

    private static bool EnsureSufficientStack(Cursor cursor)
    {
        if (RuntimeHelpers.TryEnsureSufficientExecutionStack())
            return true;

        // The inner exception tells ParseAsync that the same query can still parse on a larger stack.
        var exception = new FormatException("Group expressions are nested too deeply", new InsufficientExecutionStackException());
        exception.Data["cursor"] = cursor;
        throw exception;
    }

    private readonly record struct NodeClause(IQueryNode Node, GroupOperator Operator);

    /// <summary>Nests clauses to the right, so <c>a OR b AND c</c> becomes <c>a OR (b AND c)</c>.</summary>
    private static GroupNode BuildGroupNode(IList<NodeClause> clauses)
    {
        var right = clauses[^1].Node;
        if (clauses.Count is 1)
            return new GroupNode { Left = right };

        for (int index = clauses.Count - 2; index >= 0; index--)
            right = new GroupNode { Left = clauses[index].Node, Operator = clauses[index].Operator, Right = right };

        return (GroupNode)right;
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
