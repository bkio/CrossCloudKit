// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using FluentAssertions;
using Google.Cloud.Storage.V1;
using Moq;
using Xunit;

namespace CrossCloudKit.File.GC.Tests;

/// <summary>Needs no Google Cloud access: the storage client is a mock.</summary>
public class FileServiceGCInjectedClientTests
{
    [Fact]
    public async Task FileServiceGC_WithInjectedStorageClient_ShouldBeInitializedAndNotDisposeTheClient()
    {
        var storageClient = new Mock<StorageClient>();

        var service = new FileServiceGC("some-project", storageClient.Object, null, null);
        service.IsInitialized.Should().BeTrue();

        await service.DisposeAsync();

        storageClient.Verify(c => c.Dispose(), Times.Never, "the caller owns an injected client");
    }
}
