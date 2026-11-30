// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using System.Collections.Concurrent;

namespace CrossCloudKit.Memory.Tests.Common;

/// <summary>
/// A <see cref="SynchronizationContext"/> that runs everything posted to it on a fixed, small number of dedicated threads
/// (like a thread pool that is already as large as it will get: a container with a 2-CPU quota, a UI thread, a classic ASP.NET
/// request thread, a test runner with few worker threads).
/// <para>
/// Library code that blocks one of these threads while waiting for work that needs one of them (<c>.Wait()</c>, <c>.Result</c>,
/// holding a thread-affine lock while waiting for a continuation) deadlocks as soon as more tasks than threads are inside it.
/// Library code that only <c>await</c>s, and keeps its critical sections synchronous and self-contained, does not.
/// </para>
/// The threads are background threads, so a test that deadlocks does not keep the test host alive.
/// </summary>
public sealed class LimitedThreadSyncContext : SynchronizationContext, IDisposable
{
    private readonly BlockingCollection<(SendOrPostCallback Callback, object? State)> _queue = new();
    private readonly Thread[] _threads;

    public int ThreadCount => _threads.Length;

    public LimitedThreadSyncContext(int threadCount)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(threadCount, 1);
        _threads = new Thread[threadCount];
        for (var i = 0; i < threadCount; i++)
        {
            _threads[i] = new Thread(Loop) { IsBackground = true, Name = $"{nameof(LimitedThreadSyncContext)}-{i}" };
            _threads[i].Start();
        }
    }

    private void Loop()
    {
        SetSynchronizationContext(this);
        foreach (var (callback, state) in _queue.GetConsumingEnumerable())
            callback(state);
    }

    public override void Post(SendOrPostCallback d, object? state)
    {
        try { _queue.Add((d, state)); }
        catch (InvalidOperationException) { /* disposed: drop */ }
    }

    public override void Send(SendOrPostCallback d, object? state)
    {
        if (Current == this)
        {
            d(state);
            return;
        }
        using var done = new ManualResetEventSlim();
        Post(_ => { try { d(state); } finally { done.Set(); } }, null);
        done.Wait();
    }

    /// <summary>Starts <paramref name="work"/> on one of the context's threads; every continuation inside it is posted back to the context.</summary>
    public Task<T> RunAsync<T>(Func<Task<T>> work)
    {
        var tcs = new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
        Post(async _ =>
        {
            try { tcs.SetResult(await work()); }
            catch (Exception e) { tcs.SetException(e); }
        }, null);
        return tcs.Task;
    }

    public Task RunAsync(Func<Task> work) => RunAsync(async () => { await work(); return true; });

    public void Dispose() => _queue.CompleteAdding();
}
