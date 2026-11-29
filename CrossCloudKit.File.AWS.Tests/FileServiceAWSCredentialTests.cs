// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using System.Net;
using System.Text;
using Amazon.Runtime;
using CrossCloudKit.Interfaces;
using FluentAssertions;
using Xunit;

namespace CrossCloudKit.File.AWS.Tests;

/// <summary>
/// Credential / endpoint tests that need no AWS account: a local HTTP listener plays the role of an S3 endpoint
/// (an emulator) and records what the SDK sends.
/// </summary>
public class FileServiceAWSCredentialTests
{
    private sealed class FakeS3 : IDisposable
    {
        private readonly HttpListener _listener = new();
        public string Url { get; }
        public List<(string Path, string? SecurityToken, string? Authorization)> Requests { get; } = [];

        public FakeS3()
        {
            // Pick a free port.
            var probe = new System.Net.Sockets.TcpListener(IPAddress.Loopback, 0);
            probe.Start();
            var port = ((IPEndPoint)probe.LocalEndpoint).Port;
            probe.Stop();

            Url = $"http://127.0.0.1:{port}";
            _listener.Prefixes.Add(Url + "/");
            _listener.Start();
            _ = Task.Run(async () =>
            {
                while (_listener.IsListening)
                {
                    try
                    {
                        var ctx = await _listener.GetContextAsync();
                        lock (Requests)
                        {
                            Requests.Add((ctx.Request.Url!.AbsolutePath,
                                ctx.Request.Headers["x-amz-security-token"],
                                ctx.Request.Headers["Authorization"]));
                        }
                        var body = Encoding.UTF8.GetBytes(
                            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" +
                            "<Name>emulated-bucket</Name><KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>");
                        ctx.Response.ContentType = "application/xml";
                        ctx.Response.ContentLength64 = body.Length;
                        await ctx.Response.OutputStream.WriteAsync(body);
                        ctx.Response.Close();
                    }
                    catch
                    {
                        // listener stopped
                    }
                }
            });
        }

        public void Dispose() => _listener.Close();
    }

    [Fact]
    public async Task FileServiceAWS_WithSessionCredentialsAndServiceUrl_ShouldSendSessionTokenToThatEndpointPathStyle()
    {
        using var fake = new FakeS3();
        var credentials = new SessionAWSCredentials("test-access-key", "test-secret-key", "test-session-token");

        await using var service = new FileServiceAWS(credentials, "eu-west-1", fake.Url);
        service.IsInitialized.Should().BeTrue();

        var result = await service.ListFilesAsync("emulated-bucket");
        result.IsSuccessful.Should().BeTrue(result.ErrorMessage);

        lock (fake.Requests)
        {
            fake.Requests.Should().NotBeEmpty("the request must go to the configured endpoint");
            fake.Requests[0].Path.Should().StartWith("/emulated-bucket", "emulators need path-style addressing");
            fake.Requests[0].SecurityToken.Should().Be("test-session-token", "session credentials must be used");
            fake.Requests[0].Authorization.Should().Contain("test-access-key");
        }
    }

    [Fact]
    public async Task FileServiceAWS_WithDefaultCredentialChain_ShouldUseEnvironmentCredentials()
    {
        using var fake = new FakeS3();
        string[] names = ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"];
        var previous = names.Select(Environment.GetEnvironmentVariable).ToArray();
        try
        {
            Environment.SetEnvironmentVariable("AWS_ACCESS_KEY_ID", "env-access-key");
            Environment.SetEnvironmentVariable("AWS_SECRET_ACCESS_KEY", "env-secret-key");
            Environment.SetEnvironmentVariable("AWS_SESSION_TOKEN", "env-session-token");

            await using var service = FileServiceAWS.CreateWithDefaultCredentials("eu-west-1", fake.Url);
            service.IsInitialized.Should().BeTrue();

            var result = await service.ListFilesAsync("emulated-bucket");
            result.IsSuccessful.Should().BeTrue(result.ErrorMessage);

            lock (fake.Requests)
            {
                fake.Requests.Should().NotBeEmpty();
                fake.Requests[0].SecurityToken.Should().Be("env-session-token");
                fake.Requests[0].Authorization.Should().Contain("env-access-key");
            }
        }
        finally
        {
            for (var i = 0; i < names.Length; i++)
                Environment.SetEnvironmentVariable(names[i], previous[i]);
        }
    }

    [Fact]
    public async Task FileServiceAWS_WithInjectedS3Client_ShouldWorkAndLeaveClientUndisposed()
    {
        using var fake = new FakeS3();
        var client = new Amazon.S3.AmazonS3Client(
            new SessionAWSCredentials("test-access-key", "test-secret-key", "test-session-token"),
            new Amazon.S3.AmazonS3Config { ServiceURL = fake.Url, ForcePathStyle = true, AuthenticationRegion = "eu-west-1" });
        try
        {
            var service = new FileServiceAWS(client, "eu-west-1");
            service.IsInitialized.Should().BeTrue();
            (await service.ListFilesAsync("emulated-bucket")).IsSuccessful.Should().BeTrue();
            await service.DisposeAsync();

            // The caller owns the injected client: it must still be usable after the service is disposed.
            var again = await client.ListObjectsV2Async(new Amazon.S3.Model.ListObjectsV2Request { BucketName = "emulated-bucket" });
            again.Should().NotBeNull();
        }
        finally { client.Dispose(); }
    }

    [Fact]
    public void FileServiceAWS_ExistingAccessKeyConstructor_ShouldBeUnchanged()
    {
        var service = new FileServiceAWS("access-key", "secret-key", "eu-west-1");
        service.IsInitialized.Should().BeTrue();
    }
}
