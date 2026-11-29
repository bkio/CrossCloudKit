// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using CrossCloudKit.Interfaces;
using CrossCloudKit.Utilities.Common;
using FluentAssertions;
using Xunit;

namespace CrossCloudKit.File.Basic.Tests;

public class FileServiceBasicRootTests
{
    [Fact]
    public async Task CustomBasePath_ShouldStoreEverythingUnderItAndNothingUnderTemp()
    {
        var root = Path.Combine(Path.GetTempPath(), $"cck-file-root-{Guid.NewGuid():N}", "custom-root");
        var bucket = $"root-test-bucket-{Guid.NewGuid():N}";
        var tempFolderForBucket = Path.Combine(Path.GetTempPath(), "CrossCloudKit.File.Basic", bucket);

        await using var service = new FileServiceBasic(basePath: root);
        service.IsInitialized.Should().BeTrue();

        try
        {
            var upload = await service.UploadFileAsync(
                new StringOrStream(new MemoryStream("hello"u8.ToArray()), 5), bucket, "folder/file.txt");
            upload.IsSuccessful.Should().BeTrue(upload.ErrorMessage);

            System.IO.File.Exists(Path.Combine(root, "CrossCloudKit.File.Basic", bucket, "folder", "file.txt"))
                .Should().BeTrue("the file must live under the configured root");
            Directory.Exists(tempFolderForBucket).Should().BeFalse("nothing may be written under the default temp location");

            var list = await service.ListFilesAsync(bucket);
            list.IsSuccessful.Should().BeTrue(list.ErrorMessage);
            list.Data.FileKeys.Should().Contain("folder/file.txt");
        }
        finally
        {
            try { Directory.Delete(Path.GetDirectoryName(root)!, true); } catch { /* best effort */ }
        }
    }
}
