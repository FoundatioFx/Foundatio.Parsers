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
        return RunAsync(async () =>
        {
            await action();
            return true;
        });
    }

    public static Task<T> RunAsync<T>(Func<Task<T>> action)
    {
        var completion = new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
        var thread = new Thread(() =>
        {
            try
            {
                completion.SetResult(action().GetAwaiter().GetResult());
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
