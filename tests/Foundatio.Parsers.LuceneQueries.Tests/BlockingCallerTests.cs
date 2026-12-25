using System;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.Parsers.LuceneQueries.Visitors;
using Foundatio.Parsers.Tests;
using Foundatio.Xunit;
using Xunit;

namespace Foundatio.Parsers.LuceneQueries.Tests;

/// <summary>Limits the thread pool of the process, so it can't run at the same time as other tests.</summary>
[Trait("TestType", "Unit")]
[Collection(nameof(BlockingCallerTests))]
[CollectionDefinition(nameof(BlockingCallerTests), DisableParallelization = true)]
public class BlockingCallerTests : TestWithLoggingBase
{
    public BlockingCallerTests(ITestOutputHelper output) : base(output) { }

    [Fact]
    public Task Run_WithEveryPoolThreadBlocked_Completes()
    {
        return SmallStack.RunAsync(() =>
        {
            // Arrange
            const int clauseCount = 100;
            var node = new LuceneQueryParser().Parse(String.Join(" OR ", Enumerable.Range(0, clauseCount).Select(i => $"f{i}:v{i}")));
            int workerThreads = Environment.ProcessorCount;
            ThreadPool.GetMaxThreads(out int maxWorkerThreads, out int maxCompletionPortThreads);

            try
            {
                Assert.True(ThreadPool.SetMaxThreads(workerThreads, maxCompletionPortThreads));

                // Act
                var callers = Enumerable.Range(0, workerThreads * 2)
                    .Select(_ => Task.Run(() => RunWithLittleStack(() => ValidationVisitor.Run(node)))).ToArray();
                bool completed = Task.WaitAll(callers, TimeSpan.FromSeconds(30));

                // Assert
                Assert.True(completed, "The callers wait for pool threads that never become free.");
                Assert.All(callers, caller => Assert.Equal(clauseCount, caller.Result.ReferencedFields.Count));
            }
            finally
            {
                ThreadPool.SetMaxThreads(maxWorkerThreads, maxCompletionPortThreads);
            }

            return Task.CompletedTask;
        });
    }

    /// <summary>
    /// Uses up most of the stack first, so that even a short query has to continue on another thread. Without this,
    /// it takes a very long query on Linux, where thread pool threads have an 8 MB stack.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoOptimization)]
    private static T RunWithLittleStack<T>(Func<T> func)
    {
        Span<byte> usedStack = stackalloc byte[16 * 1024];
        return RuntimeHelpers.TryEnsureSufficientExecutionStack() ? RunWithLittleStack(func) : func();
    }
}
