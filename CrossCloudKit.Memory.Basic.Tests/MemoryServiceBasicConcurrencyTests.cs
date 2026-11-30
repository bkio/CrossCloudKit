// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using CrossCloudKit.Interfaces;
using CrossCloudKit.Interfaces.Classes;
using CrossCloudKit.Memory.Tests.Common;
using CrossCloudKit.PubSub.Basic;
using CrossCloudKit.Utilities.Common;
using FluentAssertions;
using Xunit;

namespace CrossCloudKit.Memory.Basic.Tests;

public class MemoryServiceBasicConcurrencyTests
{
    /// <summary>
    /// Regression: MemoryServiceBasic used to hold a thread-affine, named OS mutex across
    /// <c>await PublishChangeNotificationAsync</c>. With a pub/sub service attached and a subscriber whose handler
    /// yields, the continuation resumed on another thread, <c>ReleaseMutex</c> failed (the failure was swallowed),
    /// the mutex stayed owned by a pool thread, and every other writer on that scope blocked forever
    /// ("The wait completed due to an abandoned mutex" / hang after a handful of operations).
    /// </summary>
    [Fact]
    public async Task ConcurrentPublishingWrites_WithYieldingSubscriber_ShouldAllSucceed()
    {
        var pubSub = new PubSubServiceBasic();
        var memory = new MemoryServiceBasic(pubSub);
        var scope = new MemoryScopeLambda("memory-basic-concurrency-" + Guid.NewGuid().ToString("N"));

        await pubSub.SubscribeAsync(scope.Compile(), async (_, _) => { await Task.Delay(5); });

        const int writers = 16;
        const int writesPerWriter = 20;
        var succeeded = 0;
        var failures = new List<string>();

        var work = Task.WhenAll(Enumerable.Range(0, writers).Select(i => Task.Run(async () =>
        {
            for (var n = 0; n < writesPerWriter; n++)
            {
                var result = await memory.SetKeyValuesAsync(
                    scope, [new KeyValuePair<string, Primitive>($"k{i}-{n}", new Primitive(n))], true);
                lock (failures)
                {
                    if (result.IsSuccessful) succeeded++;
                    else failures.Add(result.ErrorMessage);
                }
            }
        })));

        var timedOut = false;
        try { await work.WaitAsync(TimeSpan.FromSeconds(30)); }
        catch (TimeoutException) { timedOut = true; }

        timedOut.Should().BeFalse($"writers must not hang (completed {succeeded}/{writers * writesPerWriter}, first failure: {failures.FirstOrDefault()})");
        failures.Should().BeEmpty();
        succeeded.Should().Be(writers * writesPerWriter);
    }

    /// <summary>
    /// Regression for the "N concurrent writers hang" report: the lock path must never need a second thread while it holds a
    /// thread-affine OS mutex. <see cref="MemoryServiceBasic"/> used to write its lock file through a sync-over-async wrapper
    /// (<c>FileSystemUtilities.WriteToFileEnsureWrittenToDisk</c> = <c>...Async().Wait()</c>) inside the OS mutex. The write's
    /// continuation needs a free thread of the caller's context; with more concurrent lockers than threads, every thread is parked
    /// on the OS mutex (or on that <c>.Wait()</c>) and nothing can finish. Here the context has 1 or 4 threads and 12 tasks contend on
    /// one scope (a real pool behaves the same way once its threads are used up, e.g. a container with a small CPU quota).
    /// With ONE thread no in-process waiter may park that thread at all: waiting for another task of the same process has to be an await.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task EntityLocks_FromMoreTasksThanContextThreads_ShouldNotDeadlock(int contextThreads)
    {
        var memory = new MemoryServiceBasic();
        var scope = new MemoryScopeLambda("memory-basic-limited-threads-" + Guid.NewGuid().ToString("N"));
        const int tasks = 12;
        const int iterations = 20;
        var completed = 0;

        using var context = new LimitedThreadSyncContext(contextThreads);
        // Every task is posted to the context as its own work item, so up to contextThreads of them really run at the same time.
        var work = Task.WhenAll(Enumerable.Range(0, tasks).Select(_ => context.RunAsync(async () =>
        {
            for (var n = 0; n < iterations; n++)
            {
                // Same mutex value for everybody: real contention, as on RF's global id counter.
                await using var mutex = await MemoryScopeMutex.CreateEntityScopeAsync(memory, scope, "shared-key", TimeSpan.FromMinutes(1));
                Interlocked.Increment(ref completed);
            }
        })));

        var timedOut = false;
        try { await work.WaitAsync(TimeSpan.FromSeconds(30)); }
        catch (TimeoutException) { timedOut = true; }

        timedOut.Should().BeFalse($"locking from {tasks} tasks on a {contextThreads}-thread context must not deadlock (completed {Volatile.Read(ref completed)}/{tasks * iterations})");
        completed.Should().Be(tasks * iterations);
    }
}
