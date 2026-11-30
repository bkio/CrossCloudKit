// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using CrossCloudKit.Memory.Basic;
using CrossCloudKit.Utilities.Common;
using FluentAssertions;
using Xunit;

namespace CrossCloudKit.File.Basic.Tests;

public class FileServiceBasicLockOrderTests
{
    /// <summary>
    /// Regression: <c>CopyFileAsync</c> took the lock of the source bucket and then the lock of the destination bucket, in argument order.
    /// A copy A to B running at the same time as a copy B to A held one lock each and waited for the other until the
    /// locks' 1 minute TTL expired (a lock-order cycle; the "~59 s" completion pattern). The locks are now taken in one fixed order.
    /// </summary>
    [Fact]
    public async Task CopyFile_InOppositeDirectionsAtTheSameTime_ShouldNotDeadlock()
    {
        var root = Path.Combine(Path.GetTempPath(), $"cck-file-lockorder-{Guid.NewGuid():N}");
        var bucketA = $"lock-order-a-{Guid.NewGuid():N}";
        var bucketB = $"lock-order-b-{Guid.NewGuid():N}";
        await using var service = new FileServiceBasic(memoryService: new MemoryServiceBasic(), basePath: root);
        service.IsInitialized.Should().BeTrue();

        try
        {
            foreach (var (bucket, key) in new[] { (bucketA, "a.txt"), (bucketB, "b.txt") })
            {
                var upload = await service.UploadFileAsync(new StringOrStream(new MemoryStream("data"u8.ToArray()), 4), bucket, key);
                upload.IsSuccessful.Should().BeTrue(upload.ErrorMessage);
            }

            const int rounds = 25;
            var completed = 0;
            var failures = new List<string>();

            async Task RunRoundsAsync()
            {
                for (var round = 0; round < rounds; round++)
                {
                    var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var i = round;
                    var forward = Task.Run(async () => { await start.Task; return await service.CopyFileAsync(bucketA, "a.txt", bucketB, $"from-a-{i}.txt"); });
                    var backward = Task.Run(async () => { await start.Task; return await service.CopyFileAsync(bucketB, "b.txt", bucketA, $"from-b-{i}.txt"); });
                    start.SetResult();
                    foreach (var result in await Task.WhenAll(forward, backward))
                        if (!result.IsSuccessful) failures.Add(result.ErrorMessage);
                    Interlocked.Increment(ref completed);
                }
            }

            var timedOut = false;
            try { await RunRoundsAsync().WaitAsync(TimeSpan.FromSeconds(25)); }
            catch (TimeoutException) { timedOut = true; }

            timedOut.Should().BeFalse($"opposite copies must not wait for each other's lock (completed {Volatile.Read(ref completed)}/{rounds} rounds)");
            failures.Should().BeEmpty();
        }
        finally
        {
            try { Directory.Delete(root, true); } catch { /* best effort */ }
        }
    }
}
