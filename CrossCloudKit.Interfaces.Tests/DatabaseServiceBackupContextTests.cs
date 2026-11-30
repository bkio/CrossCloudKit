// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using CrossCloudKit.Database.Basic;
using CrossCloudKit.Interfaces.Classes;
using CrossCloudKit.Memory.Basic;
using CrossCloudKit.Memory.Tests.Common;
using FluentAssertions;
using Moq;
using Xunit;

namespace CrossCloudKit.Interfaces.Tests;

public class DatabaseServiceBackupContextTests
{
    /// <summary>
    /// Regression: <see cref="DatabaseServiceBackup"/>'s constructor registers with the pub/sub service by blocking on an async method whose await
    /// captured the caller's <see cref="SynchronizationContext"/>. With a pub/sub service that really completes asynchronously (Redis, AWS, GC)
    /// and a single-threaded context, the continuation was posted to the thread that was blocked waiting for it.
    /// </summary>
    [Fact]
    public async Task Constructor_OnASingleThreadContext_WithATrulyAsyncPubSub_ShouldNotDeadlock()
    {
        var pubSub = new Mock<IPubSubService>();
        pubSub.SetupGet(p => p.IsInitialized).Returns(true);
        pubSub.Setup(p => p.SubscribeAsync(It.IsAny<string>(), It.IsAny<Func<string, string, Task>?>(), It.IsAny<Action<Exception>?>(), It.IsAny<CancellationToken>()))
            .Returns(() => Task.Run(async () => { await Task.Delay(5); return OperationResult<bool>.Success(true); }));
        var fileService = new Mock<IFileService>();
        fileService.SetupGet(f => f.IsInitialized).Returns(true);

        using var database = new DatabaseServiceBasic(
            "backup-context-" + Guid.NewGuid().ToString("N"),
            new MemoryServiceBasic(basePath: Path.Combine(Path.GetTempPath(), "cck-backup-ctx-" + Guid.NewGuid().ToString("N"))),
            Path.GetTempPath());
        using var context = new LimitedThreadSyncContext(1);
        DatabaseServiceBackup? backup = null;

        var work = context.RunAsync(() =>
        {
            backup = new DatabaseServiceBackup(database, fileService.Object, pubSub.Object, "backup-bucket");
            return Task.CompletedTask;
        });

        var finished = await Task.WhenAny(work, Task.Delay(TimeSpan.FromSeconds(15))) == work;
        try
        {
            finished.Should().BeTrue("the constructor must not deadlock on a single-threaded SynchronizationContext");
            await work;
        }
        finally
        {
            if (finished && backup != null) await backup.DisposeAsync();
        }
    }
}
