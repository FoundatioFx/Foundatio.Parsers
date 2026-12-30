using System;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.Parsers.LuceneQueries.Nodes;

namespace Foundatio.Parsers.LuceneQueries.Visitors;

/// <summary>
/// Lets visitors recurse to any depth. Each clause of a list is one level deeper in the tree, and a
/// stack overflow can't be caught: it ends the process. Check
/// <see cref="RuntimeHelpers.TryEnsureSufficientExecutionStack"/> before recursing into a group.
/// </summary>
internal static class StackGuard
{
    private const int NewStackSize = 16 * 1024 * 1024;

    public static TTask VisitOnNewStack<TTask>(Func<GroupNode, IQueryVisitorContext, TTask> visit, GroupNode node, IQueryVisitorContext context) where TTask : Task
    {
        return RunOnNewStack(() => visit(node, context));
    }

    /// <summary>
    /// Runs the action on a new thread and waits for it. Waiting keeps the visit synchronous. Awaiting it would
    /// need a free thread pool thread to continue, and callers that block on a visit can be holding all of them.
    /// </summary>
    public static TTask RunOnNewStack<TTask>(Func<TTask> action) where TTask : Task
    {
        TTask? result = null;
        ExceptionDispatchInfo? exception = null;
        var thread = new Thread(Run, NewStackSize) { IsBackground = true };
        thread.Start();
        thread.Join();
        exception?.Throw();

        return result!;

        void Run()
        {
            try
            {
                result = action();
            }
            catch (Exception ex)
            {
                exception = ExceptionDispatchInfo.Capture(ex);
            }
        }
    }
}
