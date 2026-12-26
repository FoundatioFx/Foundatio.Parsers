using System.Runtime.ExceptionServices;

namespace Foundatio.Parsers.Benchmarks;

/// <summary>
/// Runs work on one thread with a large stack. Visitors call themselves once per clause of a list, so a list of a few
/// hundred clauses overflows the stack of an ordinary thread.
/// </summary>
internal sealed class LargeStackThread : IDisposable
{
    private const int StackSize = 256 * 1024 * 1024;

    private readonly ManualResetEventSlim _hasWork = new();
    private readonly ManualResetEventSlim _isDone = new();
    private readonly Thread _thread;
    private Action? _work;
    private ExceptionDispatchInfo? _failure;

    public LargeStackThread()
    {
        _thread = new Thread(RunWork, StackSize) { IsBackground = true };
        _thread.Start();
    }

    public void Run(Action work)
    {
        _work = work;
        _failure = null;
        _isDone.Reset();
        _hasWork.Set();
        _isDone.Wait();

        _failure?.Throw();
    }

    public void Dispose()
    {
        _work = null;
        _hasWork.Set();
        _thread.Join();
        _hasWork.Dispose();
        _isDone.Dispose();
    }

    private void RunWork()
    {
        while (true)
        {
            _hasWork.Wait();
            _hasWork.Reset();
            if (_work is not { } work)
                return;

            try
            {
                work();
            }
            catch (Exception ex)
            {
                _failure = ExceptionDispatchInfo.Capture(ex);
            }

            _isDone.Set();
        }
    }
}
