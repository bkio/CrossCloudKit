// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using CrossCloudKit.Basic.DebugPanel;
using CrossCloudKit.Database.Basic;
using CrossCloudKit.File.Basic;
using CrossCloudKit.Memory.Basic;
using CrossCloudKit.Memory.Tests.Common;
using CrossCloudKit.PubSub.Basic;
using CrossCloudKit.Vector.Basic;
using FluentAssertions;
using Xunit;

namespace CrossCloudKit.Basic.DebugPanel.Tests;

/// <summary>
/// Regression: with the debug panel enabled (the default), every Basic service registers with the panel from its constructor
/// (<c>RegisterAsync(...).GetAwaiter().GetResult()</c>). The awaits inside <c>RegisterAsync</c> captured the caller's
/// <see cref="SynchronizationContext"/>, so a service constructed on a single-threaded context (a UI thread, classic ASP.NET) posted its
/// continuation to the very thread that was blocked waiting for it: the constructor never returned.
/// </summary>
[Collection("Coordinator")]
public class ServiceConstructionContextTests : IAsyncLifetime
{
    private int _port;
    private string _tempDir = null!;

    public Task InitializeAsync()
    {
        _port = TestHelpers.GetAvailablePort();
        _tempDir = TestHelpers.CreateTempDir();
        Environment.SetEnvironmentVariable("CROSSCLOUDKIT_DEBUG_PANEL_DISABLED", null); // the panel must be ON for this test
        Environment.SetEnvironmentVariable("CROSSCLOUDKIT_DEBUG_PANEL_PORT", _port.ToString());
        return Task.CompletedTask;
    }

    public async Task DisposeAsync()
    {
        // Bounded: if the bug is present the registration holds the coordinator's lock forever and an unbounded reset would hang the run.
        await Task.WhenAny(DebugPanelCoordinator.ResetAsync(), Task.Delay(TimeSpan.FromSeconds(10)));
        TestHelpers.CleanupDir(_tempDir);
        Environment.SetEnvironmentVariable("CROSSCLOUDKIT_DEBUG_PANEL_DISABLED", "true");
    }

    [Theory]
    [InlineData("memory")]
    [InlineData("pubsub")]
    [InlineData("file")]
    [InlineData("vector")]
    [InlineData("database")]
    public async Task Service_ConstructedOnASingleThreadContext_ShouldNotDeadlock(string service)
    {
        object? created = null;
        using var context = new LimitedThreadSyncContext(1);

        var work = context.RunAsync(() =>
        {
            created = service switch
            {
                "memory" => new MemoryServiceBasic(basePath: _tempDir),
                "pubsub" => new PubSubServiceBasic(_tempDir),
                "file" => new FileServiceBasic(basePath: _tempDir),
                "vector" => new VectorServiceBasic(_tempDir),
                "database" => new DatabaseServiceBasic("construction-context-test", new MemoryServiceBasic(basePath: _tempDir), _tempDir),
                _ => throw new ArgumentOutOfRangeException(nameof(service))
            };
            return Task.CompletedTask;
        });

        var constructed = await Task.WhenAny(work, Task.Delay(TimeSpan.FromSeconds(20))) == work;
        try
        {
            constructed.Should().BeTrue($"the {service} service must be constructible on a single-threaded SynchronizationContext");
            await work; // surface constructor exceptions
        }
        finally
        {
            if (constructed)
            {
                switch (created)
                {
                    case IAsyncDisposable asyncDisposable: await asyncDisposable.DisposeAsync(); break;
                    case IDisposable disposable: disposable.Dispose(); break;
                }
            }
        }
    }
}
