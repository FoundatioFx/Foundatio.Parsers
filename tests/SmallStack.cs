using System;
using System.Threading;
using System.Threading.Tasks;

namespace Foundatio.Parsers.Tests;

/// <summary>
/// Runs code on a thread with a 1 MB stack, the Windows thread pool default and the smallest of the supported platforms.
/// A stack overflow ends the test process, so a regression shows up as a crashed run and not as a failed test.
/// </summary>
internal static class SmallStack
{
    public static Task RunAsync(Func<Task> action)
    {
        var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var thread = new Thread(() =>
        {
            try
            {
                action().GetAwaiter().GetResult();
                completion.SetResult();
            }
            catch (Exception ex)
            {
                completion.SetException(ex);
            }
        }, 1024 * 1024);
        thread.Start();

        return completion.Task;
    }
}
