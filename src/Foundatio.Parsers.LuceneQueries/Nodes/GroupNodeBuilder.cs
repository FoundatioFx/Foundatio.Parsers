using System.Collections.Generic;

namespace Foundatio.Parsers.LuceneQueries.Nodes;

internal static class GroupNodeBuilder
{
    /// <summary>
    /// Joins the operands with one operator in a balanced tree, so its depth grows with the logarithm of
    /// the operand count. Splitting at half the count keeps up to three operands right nested.
    /// </summary>
    public static IQueryNode BuildBalanced(IReadOnlyList<IQueryNode> operands, GroupOperator op)
    {
        return Build(0, operands.Count);

        IQueryNode Build(int start, int count)
        {
            if (count == 1)
                return operands[start];

            int leftCount = count / 2;
            return new GroupNode
            {
                Left = Build(start, leftCount),
                Operator = op,
                Right = Build(start + leftCount, count - leftCount)
            };
        }
    }
}
