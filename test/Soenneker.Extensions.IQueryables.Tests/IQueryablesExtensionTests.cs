using System.Collections.Generic;
using System.Linq;
using Soenneker.Tests.Unit;
using System.Threading;

namespace Soenneker.Extensions.IQueryables.Tests;

// ReSharper disable once InconsistentNaming
public sealed class IQueryablesExtensionTests : UnitTest
{
    [Test]
    public async System.Threading.Tasks.Task NestedFieldLookupUsesCaseInsensitiveSegmentsOnColdAndCachedPaths()
    {
        var values = new[] { new Item { Name = "abc" }, new Item { Name = "a" } }.AsQueryable();
        for (int i = 0; i < 2; i++)
        {
            Item result = values.WhereDynamicEquals("name.LENGTH", 3).Single();
            await Assert.That(result.Name).IsEqualTo("abc");
        }
    }

    [Test]
    public async System.Threading.Tasks.ValueTask Search_skips_null_string_values(CancellationToken cancellationToken)
    {
        var values = new List<Item>
        {
            new() {Name = null},
            new() {Name = "matching value"}
        }.AsQueryable();

        List<Item> result = values.WhereDynamicSearch("matching", ["Name"]).ToList();

        await Assert.That(result.Count).IsEqualTo(1);
    }

    [Test]
    public async System.Threading.Tasks.ValueTask Null_never_matches_a_non_nullable_property(CancellationToken cancellationToken)
    {
        var values = new List<Item> {new() {Count = 1}}.AsQueryable();

        List<Item> result = values.WhereDynamicEquals("Count", null).ToList();

        await Assert.That(result.Count).IsEqualTo(0);
    }

    [Test]
    public void Cached_members_keep_concurrent_filters_independent()
    {
        var values = Enumerable.Range(0, 32).Select(i => new Item { Count = i, Name = $"item-{i}" }).AsQueryable();

        System.Threading.Tasks.Parallel.For(0, 32, i =>
        {
            Item item = values.WhereDynamicEquals("Count", i)
                              .WhereDynamicSearch($"item-{i}", ["Name"])
                              .Single();

            if (item.Count != i)
                throw new System.InvalidOperationException("A cached filter used another request's value.");
        });
    }

    private sealed class Item
    {
        public string? Name { get; init; }
        public int Count { get; init; }
    }
}
