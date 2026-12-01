using Steelax.Pufflow.Operators.Chunking;

namespace Steelax.Pufflow.Operators.Tests.Chunking;

/// <summary>
///     Direct unit tests for <see cref="ChunkBuilder{T}"/>: append-until-full with immediate release
///     (the triggering item stays inside the released chunk), partial flush via <see cref="ChunkBuilder{T}.TryTake"/>,
///     chunk content views, and the pool buffer lifecycle.
/// </summary>
public class ChunkBuilderTests
{
    [Fact]
    public void TryTakeOrAppend_ReleasesFullChunk_WhenCapacityReached()
    {
        var builder = new ChunkBuilder<int>(3);

        Assert.False(builder.TryTakeOrAppend(1, out _));
        Assert.False(builder.TryTakeOrAppend(2, out _));
        Assert.Equal(2, builder.Count);

        Assert.True(builder.TryTakeOrAppend(3, out var chunk));
        Assert.Equal([1, 2, 3], chunk.Span.ToArray());
        Assert.Equal(0, builder.Count);
        chunk.Dispose();
    }

    [Fact]
    public void TryTakeOrAppend_NextChunkStartsWithTheFollowingItem()
    {
        var builder = new ChunkBuilder<int>(2);

        Assert.False(builder.TryTakeOrAppend(1, out _));
        Assert.True(builder.TryTakeOrAppend(2, out var first));   // releases [1, 2]
        Assert.Equal(0, builder.Count);
        first.Dispose();

        // The next append starts a fresh chunk.
        Assert.False(builder.TryTakeOrAppend(3, out _));
        Assert.Equal(1, builder.Count);

        Assert.True(builder.TryTake(out var second));
        Assert.Equal([3], second.Span.ToArray());
        second.Dispose();
    }

    [Fact]
    public void TryTake_FlushesPartialChunk_ThenEmpty()
    {
        var builder = new ChunkBuilder<int>(5);

        Assert.False(builder.TryTakeOrAppend(1, out _));
        Assert.False(builder.TryTakeOrAppend(2, out _));

        Assert.True(builder.TryTake(out var chunk));
        Assert.Equal([1, 2], chunk.Span.ToArray());
        Assert.Equal(0, builder.Count);
        chunk.Dispose();

        Assert.False(builder.TryTake(out _));
    }

    [Fact]
    public void TryTake_WhenEmpty_ReturnsFalse()
    {
        var builder = new ChunkBuilder<int>(3);

        Assert.False(builder.TryTake(out _));
        Assert.Equal(0, builder.Count);
    }

    [Fact]
    public void Chunk_ContentViews_MatchItems()
    {
        var builder = new ChunkBuilder<int>(2);
        Assert.False(builder.TryTakeOrAppend(1, out _));
        Assert.True(builder.TryTakeOrAppend(2, out var chunk));

        Assert.Equal([1, 2], chunk.Span.ToArray());

        var collected = new List<int>();
        foreach (var item in chunk)
            collected.Add(item);
        Assert.Equal([1, 2], collected);

        Assert.Equal([1, 2], chunk.AsReadOnlyList());
        chunk.Dispose();
    }

    [Fact]
    public void Dispose_ReturnsBuffer_ThenTryTakeFails()
    {
        var builder = new ChunkBuilder<int>(3);
        Assert.False(builder.TryTakeOrAppend(1, out _));

        builder.Dispose();

        Assert.Equal(0, builder.Count);
        Assert.False(builder.TryTake(out _));
    }
}
