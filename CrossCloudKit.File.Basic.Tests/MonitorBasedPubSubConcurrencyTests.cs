// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using System.Net;
using CrossCloudKit.File.Common.MonitorBasedPubSub;
using CrossCloudKit.Interfaces;
using CrossCloudKit.Interfaces.Classes;
using CrossCloudKit.Interfaces.Enums;
using CrossCloudKit.Interfaces.Records;
using CrossCloudKit.Memory.Basic;
using CrossCloudKit.PubSub.Basic;
using FluentAssertions;
using Moq;
using Xunit;

namespace CrossCloudKit.File.Basic.Tests;

public class MonitorBasedPubSubConcurrencyTests
{
    /// <summary>
    /// Regression: every observation cycle (every 3 s while any notification exists) started one task and one
    /// <c>GetFileMetadataAsync</c> per file of the bucket, all at once. A bucket with 100 000 files meant 100 000 simultaneous requests
    /// (sockets, pool threads, memory) per cycle, while holding the observation lock. The requests are now bounded; the events are unchanged.
    /// </summary>
    [Fact]
    public async Task Observing_ALargeBucket_ShouldBoundTheConcurrentMetadataRequestsAndStillPublishEveryEvent()
    {
        const int fileCount = 150;
        const int allowedConcurrency = 32; // the implementation uses 16; the test only needs "bounded, far below the file count"
        var keys = Enumerable.Range(0, fileCount).Select(i => $"file-{i:D4}.txt").ToList();
        var concurrent = 0;
        var maxConcurrent = 0;
        var metadataCalls = 0;

        var fileService = new Mock<IFileService>();
        fileService
            .Setup(f => f.ListFilesAsync(It.IsAny<string>(), It.IsAny<FileListOptions?>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(OperationResult<FileListResult>.Success(new FileListResult { FileKeys = keys }));
        fileService
            .Setup(f => f.GetFileMetadataAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns(async () =>
            {
                var now = Interlocked.Increment(ref concurrent);
                int seen;
                while ((seen = Volatile.Read(ref maxConcurrent)) < now && Interlocked.CompareExchange(ref maxConcurrent, now, seen) != seen) { }
                await Task.Delay(40);
                Interlocked.Decrement(ref concurrent);
                Interlocked.Increment(ref metadataCalls);
                return OperationResult<FileMetadata>.Success(new FileMetadata { Size = 1, LastModified = DateTimeOffset.UtcNow });
            });

        var memory = new MemoryServiceBasic(basePath: Path.Combine(Path.GetTempPath(), $"cck-monitor-{Guid.NewGuid():N}"));
        var pubSub = new PubSubServiceBasic(Path.Combine(Path.GetTempPath(), $"cck-monitor-ps-{Guid.NewGuid():N}"));
        var topic = $"monitor-concurrency-{Guid.NewGuid():N}";
        var uploadedEvents = 0;
        (await pubSub.SubscribeAsync(topic, (_, _) => { Interlocked.Increment(ref uploadedEvents); return Task.CompletedTask; })).IsSuccessful.Should().BeTrue();

        await using var monitor = new MonitorBasedPubSub(fileService.Object, memory, pubSub);
        var created = await monitor.CreateNotificationAsync(
            $"monitor-bucket-{Guid.NewGuid():N}", topic, "", [FileNotificationEventType.Uploaded], pubSub);
        created.IsSuccessful.Should().BeTrue(created.ErrorMessage);

        // The first observation starts after 3 s.
        var deadline = DateTime.UtcNow.AddSeconds(25);
        while ((Volatile.Read(ref uploadedEvents) < fileCount) && DateTime.UtcNow < deadline)
            await Task.Delay(100);

        Volatile.Read(ref metadataCalls).Should().BeGreaterThanOrEqualTo(fileCount, "every file is inspected");
        Volatile.Read(ref uploadedEvents).Should().Be(fileCount, "every new file still produces its Uploaded event");
        Volatile.Read(ref maxConcurrent).Should().BeLessThanOrEqualTo(allowedConcurrency,
            $"{fileCount} files must not mean {fileCount} simultaneous metadata requests");
    }
}
