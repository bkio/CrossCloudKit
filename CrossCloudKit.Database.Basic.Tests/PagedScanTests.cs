// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using CrossCloudKit.Interfaces.Classes;
using CrossCloudKit.Memory.Basic;
using CrossCloudKit.Utilities.Common;
using FluentAssertions;
using Newtonsoft.Json.Linq;
using Xunit;

namespace CrossCloudKit.Database.Basic.Tests;

/// <summary>
/// The page token of a paginated scan is an offset into the scan, so the scan order must not change between calls: otherwise the
/// pages repeat some items and miss others.
/// </summary>
public class PagedScanTests
{
    private const int ItemCount = 120;
    private const int PageSize = 25;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Pages_of_a_scan_list_every_item_exactly_once(bool filtered)
    {
        var directory = Directory.CreateTempSubdirectory("cck-paged-").FullName;
        try
        {
            using var service = new DatabaseServiceBasic("paged-" + Guid.NewGuid().ToString("N"), new MemoryServiceBasic(basePath: directory), directory);
            for (var i = 0; i < ItemCount; i++)
            {
                var put = await service.PutItemAsync("T", new DbKey("id", $"k{i:D3}"), new JObject { ["v"] = i });
                put.IsSuccessful.Should().BeTrue();
            }

            // The filter leaves out the first 20 items and still needs several pages.
            var filter = filtered ? service.AttributeIsGreaterOrEqual("v", 20) : null;
            var expected = Enumerable.Range(filtered ? 20 : 0, filtered ? ItemCount - 20 : ItemCount).Select(i => $"k{i:D3}").ToList();

            var paged = new List<string>();
            string? token = null;
            do
            {
                var page = filter == null
                    ? await service.ScanTablePaginatedAsync("T", PageSize, token)
                    : await service.ScanTableWithFilterPaginatedAsync("T", filter, PageSize, token);
                page.IsSuccessful.Should().BeTrue();
                paged.AddRange(page.Data.Items.Select(item => item["id"]!.ToString()));
                token = page.Data.NextPageToken;
            } while (!string.IsNullOrEmpty(token));

            paged.Should().BeEquivalentTo(expected, "every item must be listed exactly once");

            // The unpaginated scan has the same order, from one call to the next.
            var whole = filter == null
                ? await service.ScanTableAsync("T")
                : await service.ScanTableWithFilterAsync("T", filter);
            whole.IsSuccessful.Should().BeTrue();
            whole.Data.Items.Select(item => item["id"]!.ToString()).Should().Equal(paged);
        }
        finally
        {
            try { Directory.Delete(directory, recursive: true); } catch (IOException) { }
        }
    }
}
