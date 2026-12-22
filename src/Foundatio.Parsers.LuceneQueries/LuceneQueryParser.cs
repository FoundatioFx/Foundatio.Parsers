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

    /// <summary>
    /// The longest run of clauses joined by one operator that keeps the right nested shape the parser has always
    /// produced. Longer runs are built as a balanced tree.
    /// </summary>
    /// <remarks>
    /// Queries typed by hand or built by a user interface rarely join more than a few dozen clauses with one operator,
    /// so they keep the same tree as before and visitors that inspect it see no change. Each level of that shape costs
    /// every recursive visitor one call, and the built-in visitor chain overflows a 1.5 MB thread pool stack at roughly
    /// 300 to 400 levels. A run of 64 clauses stays well below that and leaves room for parentheses and heavier custom
    /// visitors. A balanced run of 300,000 clauses adds about 20 levels. A cutoff of 16 would change the tree of ordinary
    /// queries with a few dozen values, and 128 or more would let a single run take a large part of a 1 MB stack.
    /// </remarks>
    private const int MaxRightNestedRunLength = 64;

    private sealed record NodeClause(IQueryNode Node, GroupOperator Operator);

    /// <summary>
    /// Builds the group for a sequence of clauses. Operators group to the right, so <c>a OR b AND c</c>
    /// means <c>a OR (b AND c)</c>, and each clause nests one level deeper than the one before it.
    /// A run of clauses joined by the same operator is associative, so a long run is built as a balanced
    /// tree instead.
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

            if (end - start + 1 > MaxRightNestedRunLength)
            {
                var operands = new List<IQueryNode>(end - start);
                for (int index = start + 1; index < end; index++)
                    operands.Add(clauses[index].Node);
                operands.Add(rest);

                // The first clause stays the left child of the run's group, so visitors that read it,
                // such as the field of a terms aggregation, still find it there.
                rest = new GroupNode
                {
                    Left = clauses[start].Node,
                    Operator = op,
                    Right = GroupNodeBuilder.BuildBalanced(operands, op)
                };
            }
            else
            {
                for (int index = end - 1; index >= start; index--)
                    rest = new GroupNode { Left = clauses[index].Node, Operator = op, Right = rest };
            }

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
