using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Foundatio.Parsers.LuceneQueries.Nodes;
using Foundatio.Parsers.LuceneQueries.Visitors;

namespace Foundatio.Parsers.LuceneQueries;

public partial class LuceneQueryParser : IQueryParser
{
    public virtual Task<IQueryNode?> ParseAsync(string query, IQueryVisitorContext? context = null)
    {
        var result = Parse(query);
        return Task.FromResult<IQueryNode?>(result);
    }

    public IQueryNode? Parse(string query, IQueryVisitorContext? context)
    {
        return ParseAsync(query, context).GetAwaiter().GetResult();
    }

    private sealed record NodeClause(IQueryNode Node, GroupOperator Operator);

    /// <summary>
    /// Builds the group for a sequence of clauses. Operators group to the right, so <c>a OR b AND c</c>
    /// means <c>a OR (b AND c)</c>. A run of clauses joined by the same operator is associative, so each run
    /// is built as a balanced tree and its depth grows with the logarithm of its clause count.
    /// </summary>
    private static GroupNode BuildGroupNode(IList<NodeClause> clauses)
    {
        var rest = clauses[^1].Node;
        if (clauses.Count == 1)
            return new GroupNode { Left = rest };

        int end = clauses.Count - 1;
        while (end > 0)
        {
            var op = clauses[end - 1].Operator;
            int start = end - 1;
            while (start > 0 && clauses[start - 1].Operator == op)
                start--;

            var operands = new List<IQueryNode>(end - start);
            for (int index = start + 1; index < end; index++)
                operands.Add(clauses[index].Node);
            operands.Add(rest);

            // The first clause stays the left child of the run's group, so visitors that read it,
            // such as the field of a terms aggregation, still find it there. Runs of up to four
            // clauses keep the right nested shape the parser has always produced.
            rest = new GroupNode
            {
                Left = clauses[start].Node,
                Operator = op,
                Right = GroupNodeBuilder.BuildBalanced(operands, op)
            };

            end = start;
        }

        return (GroupNode)rest;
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
