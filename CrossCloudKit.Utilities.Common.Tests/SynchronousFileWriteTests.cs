// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using CrossCloudKit.Memory.Tests.Common;
using FluentAssertions;
using Xunit;

namespace CrossCloudKit.Utilities.Common.Tests;

public class SynchronousFileWriteTests
{
    /// <summary>
    /// Root cause of the "N concurrent writers hang" report. <c>WriteToFileEnsureWrittenToDisk</c> used to be
    /// <c>WriteToFileEnsureWrittenToDiskAsync(...).Wait()</c>; its async continuation needs the caller's thread (or a free
    /// pool thread), so a caller that is itself the only thread available (here: a context with ONE thread) waited for itself.
    /// MemoryServiceBasic calls it inside a thread-affine OS mutex, so every other locker queued behind it and nothing finished.
    /// </summary>
    [Fact]
    public async Task WriteToFileEnsureWrittenToDisk_OnAContextWithOneThread_ShouldNotDeadlock()
    {
        var directory = Path.Combine(Path.GetTempPath(), "cck-sync-write-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(directory);
        try
        {
            using var context = new LimitedThreadSyncContext(1);
            var work = context.RunAsync(() =>
            {
                for (var i = 0; i < 50; i++)
                    FileSystemUtilities.WriteToFileEnsureWrittenToDisk($"{{\"i\":{i}}}", Path.Combine(directory, $"f{i}.json"));
                return Task.CompletedTask;
            });

            var timedOut = false;
            try { await work.WaitAsync(TimeSpan.FromSeconds(15)); }
            catch (TimeoutException) { timedOut = true; }

            timedOut.Should().BeFalse("a synchronous write must not need another thread to finish");
            for (var i = 0; i < 50; i++)
                File.ReadAllText(Path.Combine(directory, $"f{i}.json")).Should().Be($"{{\"i\":{i}}}");
        }
        finally
        {
            try { Directory.Delete(directory, true); } catch { /* best effort */ }
        }
    }

    [Fact]
    public void WriteToFileEnsureWrittenToDisk_ShouldReplaceTheContentOfAnExistingFile()
    {
        var path = Path.Combine(Path.GetTempPath(), "cck-sync-write-" + Guid.NewGuid().ToString("N") + ".json");
        try
        {
            FileSystemUtilities.WriteToFileEnsureWrittenToDisk("a-much-longer-first-content", path);
            FileSystemUtilities.WriteToFileEnsureWrittenToDisk("short", path);
            File.ReadAllText(path).Should().Be("short");
        }
        finally
        {
            File.Delete(path);
        }
    }
}
