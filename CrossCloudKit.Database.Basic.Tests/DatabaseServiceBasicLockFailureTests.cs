// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using System.Net;
using CrossCloudKit.Interfaces;
using CrossCloudKit.Interfaces.Classes;
using CrossCloudKit.Utilities.Common;
using FluentAssertions;
using Moq;
using Newtonsoft.Json.Linq;
using Xunit;

namespace CrossCloudKit.Database.Basic.Tests;

/// <summary>
/// A database operation whose lock cannot be taken or released must report it as an <see cref="OperationResult{T}"/> failure with the
/// real cause (it used to escape the public methods as a thrown exception, so a caller that only checks IsSuccessful crashed).
/// </summary>
public class DatabaseServiceBasicLockFailureTests
{
    private static DatabaseServiceBasic CreateService(Mock<IMemoryService> memory) =>
        new("lock-failure-" + Guid.NewGuid().ToString("N"), memory.Object, Path.GetTempPath());

    private static readonly DbKey Key = new("Id", "k1");

    [Fact]
    public async Task PutItem_WhenTheLockCannotBeTaken_ShouldReturnAFailureWithTheCauseInsteadOfThrowing()
    {
        var memory = new Mock<IMemoryService>();
        memory.Setup(m => m.MemoryMutexLock(It.IsAny<IMemoryScope>(), It.IsAny<string>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(OperationResult<string?>.Failure("redis is down", HttpStatusCode.ServiceUnavailable));
        using var service = CreateService(memory);

        var result = await service.PutItemAsync("lock-failure-table", Key, new JObject { ["a"] = 1 });

        result.IsSuccessful.Should().BeFalse();
        result.StatusCode.Should().Be(HttpStatusCode.InternalServerError);
        result.ErrorMessage.Should().Contain("Could not acquire the lock").And.Contain("Exception: ").And.Contain("redis is down");
    }

    [Fact]
    public async Task ScanTable_WhenTheMasterLockCannotBeTaken_ShouldReturnAFailure()
    {
        var memory = new Mock<IMemoryService>();
        memory.Setup(m => m.MemoryMutexMasterLock(It.IsAny<IMemoryScope>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(OperationResult<string?>.Failure("redis is down", HttpStatusCode.ServiceUnavailable));
        using var service = CreateService(memory);

        var result = await service.ScanTableAsync("lock-failure-table");

        result.IsSuccessful.Should().BeFalse();
        result.ErrorMessage.Should().Contain("Could not acquire the lock").And.Contain("redis is down");
    }

    [Fact]
    public async Task GetItem_WhenTheLockCannotBeReleased_ShouldSayTheOperationCompletedButTheReleaseFailed()
    {
        var memory = new Mock<IMemoryService>();
        memory.Setup(m => m.MemoryMutexLock(It.IsAny<IMemoryScope>(), It.IsAny<string>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(OperationResult<string?>.Success("lock-1"));
        memory.Setup(m => m.MemoryMutexUnlock(It.IsAny<IMemoryScope>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(OperationResult<bool>.Failure("unlock refused", HttpStatusCode.InternalServerError));
        using var service = CreateService(memory);

        var result = await service.GetItemAsync("lock-failure-table", Key);

        result.IsSuccessful.Should().BeFalse();
        result.ErrorMessage.Should().Contain("completed").And.Contain("releasing its lock failed").And.Contain("unlock refused");
    }

    [Fact]
    public async Task GetItem_WhenTheCallerCancels_ShouldStillPropagateCancellationAndReleaseNothingItDidNotTake()
    {
        var memory = new Mock<IMemoryService>();
        // The lock is always taken by somebody else, so the caller waits until it cancels.
        memory.Setup(m => m.MemoryMutexLock(It.IsAny<IMemoryScope>(), It.IsAny<string>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(OperationResult<string?>.Success(null));
        using var service = CreateService(memory);
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(300));

        var act = async () => await service.GetItemAsync("lock-failure-table", Key, null, cts.Token);

        await act.Should().ThrowAsync<OperationCanceledException>();
        memory.Verify(m => m.MemoryMutexUnlock(It.IsAny<IMemoryScope>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task UnlockAfterACancelledOperation_ShouldNotBeCancelledByTheCallersToken()
    {
        // MemoryScopeMutex releases with CancellationToken.None: a cancelled token must not leave the lock taken until its TTL.
        var memory = new Mock<IMemoryService>();
        CancellationToken tokenSeenByUnlock = new(true);
        memory.Setup(m => m.MemoryMutexLock(It.IsAny<IMemoryScope>(), It.IsAny<string>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(OperationResult<string?>.Success("lock-1"));
        memory.Setup(m => m.MemoryMutexUnlock(It.IsAny<IMemoryScope>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Callback<IMemoryScope, string, string, CancellationToken>((_, _, _, token) => tokenSeenByUnlock = token)
            .ReturnsAsync(OperationResult<bool>.Success(true));

        using var cts = new CancellationTokenSource();
        var mutex = await MemoryScopeMutex.CreateEntityScopeAsync(memory.Object, new MemoryScopeLambda("scope"), "v", TimeSpan.FromMinutes(1), cts.Token);
        await cts.CancelAsync();
        await mutex.DisposeAsync();

        tokenSeenByUnlock.CanBeCanceled.Should().BeFalse("unlock uses CancellationToken.None");
    }
}
