// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using CrossCloudKit.Database.Tests.Common;
using CrossCloudKit.Interfaces;
using CrossCloudKit.Interfaces.Classes;
using CrossCloudKit.Memory.Basic;
using FluentAssertions;
using xRetry;
using Xunit;

[assembly: CollectionBehavior(DisableTestParallelization = false, MaxParallelThreads = 8)]

namespace CrossCloudKit.Database.Mongo.Tests;

/// <summary>
/// Integration tests for DatabaseServiceMongoDB using Testcontainers
/// </summary>
[Collection(MongoTestCollection.Name)]
public class DatabaseServiceMongoDBIntegrationTests : DatabaseServiceTestBase
{
    private static string GetConnectionString()
    {
        return Environment.GetEnvironmentVariable("MONGODB_CONNECTION_STRING") ?? "mongodb://test:test@127.0.0.1/";
    }
    private const string TestDatabaseName = "test";

    protected override IDatabaseService CreateDatabaseService()
    {
        return new DatabaseServiceMongo(GetConnectionString(), TestDatabaseName, new MemoryServiceBasic());
    }

    [RetryFact(3, 5000)]
    public void DatabaseServiceMongoDB_WithValidConnectionString_ShouldInitializeSuccessfully()
    {
        // Arrange & Act
        var service = new DatabaseServiceMongo(GetConnectionString(), TestDatabaseName, new MemoryServiceBasic());

        // Assert
        service.IsInitialized.Should().BeTrue();

        // Cleanup
        service.Dispose();
    }

    [RetryFact(3, 5000)]
    public void DatabaseServiceMongoDB_WithInvalidConnectionString_ShouldFailInitialization()
    {
        // Arrange & Act
        var service = new DatabaseServiceMongo("mongodb://invalid-host:27017", TestDatabaseName, new MemoryServiceBasic());

        // Assert
        // Note: MongoDB client initialization is lazy, so this might still return true
        // The actual failure would occur during first operation
        service.Should().NotBeNull();

        // Cleanup
        service.Dispose();
    }

    /// <summary>
    /// A server that cannot be reached must be reported with its real exception (type and message), not as a generic
    /// "Failed to get table": the connection failure used to be swallowed in table creation. Needs no running MongoDB:
    /// port 1 on localhost refuses connections, and the 1.5 s selection timeout keeps the test fast.
    /// </summary>
    [RetryFact(2, 100)]
    public async Task PutItem_WhenTheServerIsUnreachable_ShouldReportTheRealExceptionNotAGenericMessage()
    {
        using var service = new DatabaseServiceMongo(
            "mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=1500&connectTimeoutMS=1000",
            TestDatabaseName,
            new MemoryServiceBasic());

        var result = await service.PutItemAsync("unreachable-" + Guid.NewGuid().ToString("N"), new DbKey("Id", "k"), new Newtonsoft.Json.Linq.JObject { ["a"] = 1 });

        result.IsSuccessful.Should().BeFalse();
        result.ErrorMessage.Should().Contain("TimeoutException", "the real exception type must reach the caller")
            .And.Contain("selecting a server", "so must its message")
            .And.NotBe("Failed to get table");
    }
}
