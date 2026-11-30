// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using System.Net;
using CrossCloudKit.Interfaces.Classes;
using CrossCloudKit.Interfaces.Classes.Asp;
using CrossCloudKit.Memory.Tests.Common;
using CrossCloudKit.Utilities.Common;
using FluentAssertions;
using Microsoft.Extensions.Caching.Distributed;
using Moq;
using Xunit;

namespace CrossCloudKit.Interfaces.Tests;

public class MemoryServiceDistributedCacheContextTests
{
    /// <summary>
    /// Regression: <c>IDistributedCache</c>'s synchronous methods block on the async implementation, whose awaits captured the caller's
    /// <see cref="SynchronizationContext"/>. With a memory service that really completes asynchronously (Redis over the network) and a
    /// single-threaded context (UI thread, classic ASP.NET), the continuation was posted to the thread that was blocked: a deadlock.
    /// The fake completes on another thread, as a network call does.
    /// </summary>
    [Theory]
    [InlineData("get")]
    [InlineData("set")]
    [InlineData("refresh")]
    [InlineData("remove")]
    public async Task SynchronousMethods_OnASingleThreadContext_WithATrulyAsyncMemoryService_ShouldNotDeadlock(string method)
    {
        var memory = new Mock<IMemoryService>();
        memory.Setup(m => m.GetKeyValueAsync(It.IsAny<IMemoryScope>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns(() => Task.Run(async () => { await Task.Delay(5); return OperationResult<Primitive?>.Success(new Primitive(new byte[] { 1, 2, 3 })); }));
        memory.Setup(m => m.SetKeyValuesAsync(It.IsAny<IMemoryScope>(), It.IsAny<IEnumerable<KeyValuePair<string, Primitive>>>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()))
            .Returns(() => Task.Run(async () => { await Task.Delay(5); return OperationResult<bool>.Success(true); }));
        memory.Setup(m => m.SetKeyExpireTimeAsync(It.IsAny<IMemoryScope>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .Returns(() => Task.Run(async () => { await Task.Delay(5); return OperationResult<bool>.Success(true); }));
        memory.Setup(m => m.DeleteAllKeysAsync(It.IsAny<IMemoryScope>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()))
            .Returns(() => Task.Run(async () => { await Task.Delay(5); return OperationResult<bool>.Success(true); }));

        var cache = new MemoryServiceDistributedCache(memory.Object, new MemoryScopeLambda("cache-context-test"));
        using var context = new LimitedThreadSyncContext(1);

        var work = context.RunAsync(() =>
        {
            switch (method)
            {
                case "get": cache.Get("k"); break;
                case "set": cache.Set("k", [1, 2, 3], new DistributedCacheEntryOptions { AbsoluteExpirationRelativeToNow = TimeSpan.FromMinutes(1) }); break;
                case "refresh": cache.Refresh("k"); break;
                case "remove": cache.Remove("k"); break;
            }
            return Task.CompletedTask;
        });

        var finished = await Task.WhenAny(work, Task.Delay(TimeSpan.FromSeconds(15))) == work;
        finished.Should().BeTrue($"IDistributedCache.{method} must not deadlock on a single-threaded SynchronizationContext");
    }
}
