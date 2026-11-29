// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using CrossCloudKit.Memory.Basic;
using FluentAssertions;
using Google.Cloud.Datastore.V1;
using Moq;
using Xunit;

namespace CrossCloudKit.Database.GC.Tests;

/// <summary>Needs no Google Cloud access: the Datastore database is a mock.</summary>
public class DatabaseServiceGCInjectedClientTests
{
    [Fact]
    public void DatabaseServiceGC_WithInjectedDatastoreDb_ShouldBeInitialized()
    {
        var datastoreDb = new Mock<DatastoreDb>();

        var service = new DatabaseServiceGC(datastoreDb.Object, new MemoryServiceBasic());

        service.IsInitialized.Should().BeTrue();
    }
}
