// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using FluentAssertions;
using Xunit;

namespace CrossCloudKit.PubSub.Basic.Tests;

public class PubSubServiceBasicPollingTests
{
    /// <summary>
    /// Regression: <c>PollForMessagesAsync</c> awaited the subscribers while holding the thread-affine, named OS mutex of the topic.
    /// With a subscriber that yields, the continuation resumed on another thread, <c>ReleaseMutex</c> failed (swallowed) and the mutex
    /// stayed owned by an idle pool thread: the next <c>PublishAsync</c> on that topic (which takes the same mutex) blocked until that
    /// thread was retired by the pool (about 20 s), and every further poll tick parked one more thread behind it.
    /// It is the same bug MemoryServiceBasic had before 2026.11.30.80, in the other service that ReflectiveForms uses.
    /// Two services of one process have different ids, so a message published by one is "undelivered" for the other and is delivered by its poll.
    /// </summary>
    [Fact]
    public async Task PollingASubscriberThatYields_ShouldNotLeaveTheTopicMutexOwned()
    {
        var publisher = new PubSubServiceBasic();
        var subscriber = new PubSubServiceBasic();
        try
        {
            await RunAsync(publisher, subscriber);
        }
        finally
        {
            // Bounded: if the bug is present, disposing would wait on the same leaked mutex and hang the whole test run.
            await Task.WhenAny(
                Task.WhenAll(publisher.DisposeAsync().AsTask(), subscriber.DisposeAsync().AsTask()),
                Task.Delay(TimeSpan.FromSeconds(5)));
        }
    }

    private static async Task RunAsync(PubSubServiceBasic publisher, PubSubServiceBasic subscriber)
    {
        var topics = Enumerable.Range(0, 6).Select(i => $"cck-poll-mutex-{Guid.NewGuid():N}-{i}").ToArray();
        var received = 0;

        foreach (var topic in topics)
        {
            var subscribed = await subscriber.SubscribeAsync(topic, async (_, _) =>
            {
                await Task.Delay(30); // a real continuation: it resumes on a pool thread
                Interlocked.Increment(ref received);
            });
            subscribed.IsSuccessful.Should().BeTrue(subscribed.ErrorMessage);
        }
        foreach (var topic in topics)
        {
            var published = await publisher.PublishAsync(topic, "first");
            published.IsSuccessful.Should().BeTrue(published.ErrorMessage);
        }

        // The subscriber's timer polls every 2 s.
        var deadline = DateTime.UtcNow.AddSeconds(20);
        while (Volatile.Read(ref received) < topics.Length && DateTime.UtcNow < deadline)
            await Task.Delay(50);
        received.Should().Be(topics.Length, "every topic's message is delivered by the subscriber's poll");

        // Publishing again takes the same topic mutexes, from other threads than the pollers' ones.
        var publishAgain = Task.WhenAll(topics.Select(topic => Task.Run(() => publisher.PublishAsync(topic, "second"))));
        var timedOut = false;
        try { await publishAgain.WaitAsync(TimeSpan.FromSeconds(8)); }
        catch (TimeoutException) { timedOut = true; }

        timedOut.Should().BeFalse("a poll must not leave a topic's OS mutex owned by an idle pool thread");
        (await publishAgain).Should().OnlyContain(r => r.IsSuccessful);
    }
}
