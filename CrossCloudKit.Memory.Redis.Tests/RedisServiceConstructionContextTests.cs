// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using CrossCloudKit.Memory.Redis.Common;
using CrossCloudKit.Memory.Tests.Common;
using CrossCloudKit.PubSub.Redis;
using FluentAssertions;
using Xunit;

namespace CrossCloudKit.Memory.Redis.Tests;

public class RedisServiceConstructionContextTests
{
    /// <summary>
    /// Regression: the Redis services connect from their constructor (<c>InitializeConnectionAsync().GetAwaiter().GetResult()</c>) and the
    /// awaited connect captured the caller's <see cref="SynchronizationContext"/>. Constructed on a single-threaded context (a UI thread,
    /// classic ASP.NET), the continuation was posted to the thread that was blocked waiting for it and the constructor never returned.
    /// </summary>
    [Theory]
    [InlineData("memory")]
    [InlineData("pubsub")]
    public async Task RedisService_ConstructedOnASingleThreadContext_ShouldNotDeadlock(string service)
    {
        var options = RedisCommonFunctionalities.GetRedisConnectionOptionsFromEnvironmentForTesting();
        object? created = null;
        using var context = new LimitedThreadSyncContext(1);

        var work = context.RunAsync(() =>
        {
            created = service == "memory" ? new MemoryServiceRedis(options) : new PubSubServiceRedis(options);
            return Task.CompletedTask;
        });

        var constructed = await Task.WhenAny(work, Task.Delay(TimeSpan.FromSeconds(20))) == work;
        try
        {
            constructed.Should().BeTrue($"the Redis {service} service must be constructible on a single-threaded SynchronizationContext");
            await work;
        }
        finally
        {
            if (constructed && created is IAsyncDisposable disposable)
                await disposable.DisposeAsync();
        }
    }
}
