using System;
using System.Linq;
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
            const int clauseCount = 10_000;
            var node = new LuceneQueryParser().Parse(String.Join(" OR ", Enumerable.Range(0, clauseCount).Select(i => $"f{i}:v{i}")));
            int workerThreads = Environment.ProcessorCount;
            ThreadPool.GetMaxThreads(out int maxWorkerThreads, out int maxCompletionPortThreads);

            try
            {
                Assert.True(ThreadPool.SetMaxThreads(workerThreads, maxCompletionPortThreads));

                // Act
                var callers = Enumerable.Range(0, workerThreads * 2).Select(_ => Task.Run(() => ValidationVisitor.Run(node))).ToArray();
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
}
