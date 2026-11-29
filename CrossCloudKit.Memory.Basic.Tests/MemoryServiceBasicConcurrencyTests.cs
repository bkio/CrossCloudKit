// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using CrossCloudKit.Interfaces;
using CrossCloudKit.Interfaces.Classes;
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
}
