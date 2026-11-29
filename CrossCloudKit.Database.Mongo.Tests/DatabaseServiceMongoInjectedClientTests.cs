// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using CrossCloudKit.Memory.Basic;
using FluentAssertions;
using MongoDB.Driver;
using Moq;
using Xunit;

namespace CrossCloudKit.Database.Mongo.Tests;

/// <summary>Needs no MongoDB server: the client is a mock.</summary>
public class DatabaseServiceMongoInjectedClientTests
{
    [Fact]
    public void DatabaseServiceMongo_WithInjectedClient_ShouldUseItAndNotDisposeIt()
    {
        var database = new Mock<IMongoDatabase>();
        var client = new Mock<IMongoClient>();
        client.Setup(c => c.GetDatabase("injected-db", It.IsAny<MongoDatabaseSettings>())).Returns(database.Object);

        var service = new DatabaseServiceMongo(client.Object, "injected-db", new MemoryServiceBasic());

        service.IsInitialized.Should().BeTrue();
        client.Verify(c => c.GetDatabase("injected-db", It.IsAny<MongoDatabaseSettings>()), Times.Once);

        service.Dispose();

        client.Verify(c => c.Dispose(), Times.Never, "the caller owns an injected client");
    }
}
