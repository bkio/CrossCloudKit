// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using Amazon.DynamoDBv2;
using Amazon.Runtime;
using CrossCloudKit.Database.Tests.Common;
using CrossCloudKit.Interfaces;
using CrossCloudKit.Interfaces.Classes;
using CrossCloudKit.Memory.Basic;
using CrossCloudKit.Utilities.Common;
using FluentAssertions;
using Newtonsoft.Json.Linq;
using xRetry;
using Xunit;

[assembly: CollectionBehavior(DisableTestParallelization = false, MaxParallelThreads = 8)]

namespace CrossCloudKit.Database.AWS.Tests;

/// <summary>
/// Integration tests for DatabaseServiceAWS using AWS credentials
/// </summary>
public class DatabaseServiceAWSIntegrationTests : DatabaseServiceTestBase
{
    private static string GetAWSAccessKey()
    {
        return Environment.GetEnvironmentVariable("AWS_ACCESS_KEY") ?? "";
    }

    private static string GetAWSSecretKey()
    {
        return Environment.GetEnvironmentVariable("AWS_SECRET_KEY") ?? "";
    }

    private static string GetAWSRegion()
    {
        return Environment.GetEnvironmentVariable("AWS_REGION") ?? "us-east-1";
    }

    protected override IDatabaseService CreateDatabaseService()
    {
        var accessKey = GetAWSAccessKey();
        var secretKey = GetAWSSecretKey();
        var region = GetAWSRegion();
        var memoryService = new MemoryServiceBasic();

        // Optional: run the suite against DynamoDB Local (java -jar DynamoDBLocal.jar -inMemory -port 8000)
        var localUrl = Environment.GetEnvironmentVariable("AWS_DYNAMODB_LOCAL_URL");
        if (!string.IsNullOrEmpty(localUrl))
        {
            return new DatabaseServiceAWS(localUrl, memoryService);
        }

        // If credentials are not provided, return a service that will fail initialization
        if (string.IsNullOrEmpty(accessKey) || string.IsNullOrEmpty(secretKey))
        {
            return new DatabaseServiceAWS("invalid-key", "invalid-secret", region, memoryService);
        }

        return new DatabaseServiceAWS(accessKey, secretKey, region, memoryService);
    }


    [RetryFact(3, 5000)]
    public void DatabaseServiceAWS_WithValidCredentials_ShouldInitializeSuccessfully()
    {
        // Arrange
        var accessKey = GetAWSAccessKey();
        var secretKey = GetAWSSecretKey();
        var region = GetAWSRegion();
        var memoryService = new MemoryServiceBasic();

        // Skip if no credentials provided
        if (string.IsNullOrEmpty(accessKey) || string.IsNullOrEmpty(secretKey))
        {
            return;
        }

        // Act
        var service = new DatabaseServiceAWS(accessKey, secretKey, region, memoryService);

        // Assert
        service.IsInitialized.Should().BeTrue();

        // Cleanup
        service.Dispose();
    }

    [RetryFact(3, 5000)]
    public void DatabaseServiceAWS_WithInvalidCredentials_ShouldFailInitialization()
    {
        var memoryService = new MemoryServiceBasic();

        // Arrange & Act
        var service = new DatabaseServiceAWS("invalid-access-key", "invalid-secret-key", "us-east-1", memoryService);

        // Assert
        service.IsInitialized.Should().BeFalse();

        // Cleanup
        service.Dispose();
    }

    // ---- Credential / client injection (run against DynamoDB Local; skipped when AWS_DYNAMODB_LOCAL_URL is not set) ----

    private static string? GetLocalUrl()
    {
        var url = Environment.GetEnvironmentVariable("AWS_DYNAMODB_LOCAL_URL");
        return string.IsNullOrEmpty(url) ? null : url;
    }

    private static async Task AssertRoundTripAsync(DatabaseServiceAWS service)
    {
        service.IsInitialized.Should().BeTrue();
        var table = $"cred-test-{Guid.NewGuid():N}";
        var key = new DbKey("Id", new Primitive("k1"));
        try
        {
            var put = await service.PutItemAsync(table, key, new JObject { ["Name"] = "x" });
            put.IsSuccessful.Should().BeTrue(put.ErrorMessage);
            var get = await service.GetItemAsync(table, key);
            get.IsSuccessful.Should().BeTrue(get.ErrorMessage);
            get.Data!["Name"]!.Value<string>().Should().Be("x");
        }
        finally
        {
            await service.DropTableAsync(table);
        }
    }

    private static IAmazonDynamoDB GetOwnedClient(DatabaseServiceAWS service) =>
        (IAmazonDynamoDB)typeof(DatabaseServiceAWS)
            .GetField("_dynamoDbClient", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
            .GetValue(service)!;

    [RetryFact(3, 100)]
    public void ClientsCreatedByTheService_ShouldUseStandardRetryModeWithFifteenAttempts()
    {
        // No request is sent: only the configuration of the clients the service builds for itself is checked.
        var memory = new MemoryServiceBasic();
        var services = new[]
        {
            new DatabaseServiceAWS("AKIAEXAMPLEEXAMPLE", "secretsecretsecretsecret", "eu-west-1", memory),
            new DatabaseServiceAWS("http://localhost:8000", memory),
            new DatabaseServiceAWS(new Amazon.Runtime.BasicAWSCredentials("a", "b"), "eu-west-1", memory),
            DatabaseServiceAWS.CreateWithDefaultCredentials("eu-west-1", memory)
        };
        foreach (var service in services)
        {
            using (service)
            {
                service.IsInitialized.Should().BeTrue();
                var config = GetOwnedClient(service).Config;
                config.RetryMode.Should().Be(Amazon.Runtime.RequestRetryMode.Standard);
                config.MaxErrorRetry.Should().Be(14, "1 try + 14 retries; the SDK default is 10");
            }
        }
    }

    [RetryFact(3, 100)]
    public void AClientInjectedByTheCaller_ShouldKeepTheCallersRetryConfiguration()
    {
        using var client = new AmazonDynamoDBClient("none", "none", new AmazonDynamoDBConfig
        {
            ServiceURL = "http://localhost:8000",
            RetryMode = Amazon.Runtime.RequestRetryMode.Adaptive,
            MaxErrorRetry = 2
        });
        using var service = new DatabaseServiceAWS(client, new MemoryServiceBasic());

        var config = GetOwnedClient(service).Config;
        config.RetryMode.Should().Be(Amazon.Runtime.RequestRetryMode.Adaptive);
        config.MaxErrorRetry.Should().Be(2);
    }

    [RetryFact(3, 1000)]
    public async Task AFailedDynamoDbRequest_ShouldReturnTheExceptionTypeAwsErrorCodeAndRequestId()
    {
        var url = GetLocalUrl();
        if (url == null) return;

        using var service = new DatabaseServiceAWS(url, new MemoryServiceBasic());

        // A table name DynamoDB rejects (spaces and '!' are not allowed): the service answers with a ValidationException.
        var result = await service.PutItemAsync("not a valid table name!", new DbKey("Id", "k"), new JObject { ["a"] = 1 });

        result.IsSuccessful.Should().BeFalse();
        result.ErrorMessage.Should().Contain("AmazonDynamoDBException");
        result.ErrorMessage.Should().Contain("AWS ErrorCode=ValidationException");
        result.ErrorMessage.Should().MatchRegex(@"RequestId=\S+", "AWS support needs the request id");
        result.ErrorMessage.Should().Contain("StatusCode=400");
    }

    [RetryFact(3, 5000)]
    public async Task DatabaseServiceAWS_WithTableNamePrefix_ShouldPrefixEveryDynamoDbTableIncludingTheSystemTable()
    {
        var url = GetLocalUrl();
        if (url == null) return;

        var prefix = $"rfp{Guid.NewGuid().ToString("N")[..8]}-";
        var service = new DatabaseServiceAWS(url, new MemoryServiceBasic()) { TableNamePrefix = prefix };
        using var raw = new AmazonDynamoDBClient("none", "none", new AmazonDynamoDBConfig { ServiceURL = url });
        var logicalTable = $"entities-{Guid.NewGuid():N}";
        try
        {
            var put = await service.PutItemAsync(logicalTable, new DbKey("Id", new Primitive("k1")), new JObject { ["Name"] = "x" });
            put.IsSuccessful.Should().BeTrue(put.ErrorMessage);

            var all = new List<string>();
            string? last = null;
            do
            {
                var page = await raw.ListTablesAsync(new Amazon.DynamoDBv2.Model.ListTablesRequest { ExclusiveStartTableName = last });
                all.AddRange(page.TableNames);
                last = page.LastEvaluatedTableName;
            } while (last != null);

            var mine = all.Where(t => t.Contains(logicalTable) || t.Contains("cross-cloud-kit-database-system-table")).ToList();
            mine.Should().Contain(t => t == $"{prefix}{logicalTable}-Id");
            mine.Where(t => t.Contains("cross-cloud-kit-database-system-table") && t.StartsWith(prefix)).Should().NotBeEmpty(
                "the system (registry) table must carry the prefix too");
            all.Where(t => t.Contains(logicalTable)).Should().OnlyContain(t => t.StartsWith(prefix));
        }
        finally
        {
            await service.DropTableAsync(logicalTable);
            service.Dispose();
        }
    }

    [RetryFact(3, 5000)]
    public async Task DatabaseServiceAWS_WithSessionCredentials_ShouldReadAndWrite()
    {
        var url = GetLocalUrl();
        if (url == null) return;

        var credentials = new SessionAWSCredentials("TESTACCESSKEYID", "testsecretkey", "TESTSESSIONTOKEN");
        var service = new DatabaseServiceAWS(credentials, "eu-west-1", new MemoryServiceBasic(), null, url);
        try { await AssertRoundTripAsync(service); }
        finally { service.Dispose(); }
    }

    [RetryFact(3, 5000)]
    public async Task DatabaseServiceAWS_WithInjectedClient_ShouldWorkAndLeaveClientUndisposed()
    {
        var url = GetLocalUrl();
        if (url == null) return;

        var client = new AmazonDynamoDBClient(
            new SessionAWSCredentials("TESTACCESSKEYID", "testsecretkey", "TESTSESSIONTOKEN"),
            new AmazonDynamoDBConfig { ServiceURL = url, AuthenticationRegion = "eu-west-1" });
        try
        {
            var service = new DatabaseServiceAWS(client, new MemoryServiceBasic());
            await AssertRoundTripAsync(service);
            service.Dispose();

            // The caller owns the injected client: it must still be usable after the service is disposed.
            var tables = await client.ListTablesAsync();
            tables.Should().NotBeNull();
        }
        finally { client.Dispose(); }
    }

    [RetryFact(3, 5000)]
    public async Task DatabaseServiceAWS_WithDefaultCredentialChain_ShouldReadAndWrite()
    {
        var url = GetLocalUrl();
        if (url == null) return;

        string[] names = ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"];
        var previous = names.Select(Environment.GetEnvironmentVariable).ToArray();
        try
        {
            Environment.SetEnvironmentVariable("AWS_ACCESS_KEY_ID", "ENVACCESSKEYID");
            Environment.SetEnvironmentVariable("AWS_SECRET_ACCESS_KEY", "envsecretkey");
            Environment.SetEnvironmentVariable("AWS_SESSION_TOKEN", "ENVSESSIONTOKEN");

            var service = DatabaseServiceAWS.CreateWithDefaultCredentials("eu-west-1", new MemoryServiceBasic(), null, url);
            try { await AssertRoundTripAsync(service); }
            finally { service.Dispose(); }
        }
        finally
        {
            for (var i = 0; i < names.Length; i++)
                Environment.SetEnvironmentVariable(names[i], previous[i]);
        }
    }
}
