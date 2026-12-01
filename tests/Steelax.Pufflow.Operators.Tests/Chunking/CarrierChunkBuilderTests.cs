using Steelax.Pufflow.Operators.Chunking;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Tests.Chunking;

/// <summary>
///     Direct unit tests for <see cref="CarrierChunkBuilder{T}"/>: the watermark attached to an emitted chunk
///     must be the maximum of all carriers (data or bare progress) appended since the last release, and it must
///     reset for the next window.
/// </summary>
public class CarrierChunkBuilderTests
{
    [Fact]
    public void TryTakeOrAppend_ReleasesChunkWithMaxWatermark()
    {
        var builder = new CarrierChunkBuilder<int>(2);

        Assert.False(builder.TryTakeOrAppend(new Carrier<int>(1, Watermark.From(10)), out _));
        Assert.True(builder.TryTakeOrAppend(new Carrier<int>(2, Watermark.From(30)), out var chunk));

        Assert.True(chunk.HasValue);
        Assert.Equal(Watermark.From(30), chunk.Watermark);
        Assert.Equal([1, 2], chunk.Value.Span.ToArray());
        chunk.Value.Dispose();
    }

    [Fact]
    public void BareItems_RaiseWatermark_WithoutConsumingSlots()
    {
        var builder = new CarrierChunkBuilder<int>(2);

        Assert.False(builder.TryTakeOrAppend(new Carrier<int>(1, Watermark.From(10)), out _));
        Assert.False(builder.TryTakeOrAppend(new Carrier<int>(Watermark.From(50)), out _));
        Assert.False(builder.TryTakeOrAppend(new Carrier<int>(Watermark.From(60)), out _));

        // One value appended — the bares only raised the maximum watermark.
        Assert.Equal(2, builder.Count);

        Assert.True(builder.TryTake(out var chunk));
        Assert.True(chunk.HasValue);
        Assert.Equal(Watermark.From(60), chunk.Watermark);
        Assert.Equal([1], chunk.Value.Span.ToArray());
        chunk.Value.Dispose();
    }

    [Fact]
    public void TryTake_BareOnly_EmitsProgressCarrier_ThenFalse()
    {
        var builder = new CarrierChunkBuilder<int>(4);

        Assert.False(builder.TryTakeOrAppend(new Carrier<int>(Watermark.From(42)), out _));

        Assert.True(builder.TryTake(out var chunk));
        Assert.False(chunk.HasValue);
        Assert.Equal(Watermark.From(42), chunk.Watermark);

        Assert.False(builder.TryTake(out _));
    }

    [Fact]
    public void NothingWatermark_IsNotFabricated()
    {
        var builder = new CarrierChunkBuilder<int>(4);

        Assert.False(builder.TryTakeOrAppend(new Carrier<int>(1, Watermark.Nothing), out _));
        Assert.True(builder.TryTake(out var chunk));
        Assert.True(chunk.HasValue);
        Assert.True(chunk.Watermark.IsNothing);

    }

    [Fact]
    public void Watermark_ResetsAfterRelease()
    {
        var builder = new CarrierChunkBuilder<int>(1);

        Assert.True(builder.TryTakeOrAppend(new Carrier<int>(1, Watermark.From(10)), out var first));
        Assert.Equal(Watermark.From(10), first.Watermark);
        first.Value.Dispose();

        // The next window starts with a fresh watermark.
        Assert.True(builder.TryTakeOrAppend(new Carrier<int>(2, Watermark.From(5)), out var second));
        Assert.Equal(Watermark.From(5), second.Watermark);
        second.Value.Dispose();
    }

    [Fact]
    public void Count_IncludesBareProgressMarker()
    {
        var builder = new CarrierChunkBuilder<int>(4);

        Assert.False(builder.TryTakeOrAppend(new Carrier<int>(Watermark.From(30)), out _));
        Assert.Equal(1, builder.Count);
    }

    [Fact]
    public void Dispose_ResetsWatermark()
    {
        var builder = new CarrierChunkBuilder<int>(4);

        Assert.False(builder.TryTakeOrAppend(new Carrier<int>(Watermark.From(30)), out _));
        builder.Dispose();

        Assert.False(builder.TryTakeOrAppend(new Carrier<int>(Watermark.From(5)), out _));
        Assert.True(builder.TryTake(out var chunk));
        Assert.False(chunk.HasValue);
        Assert.Equal(Watermark.From(5), chunk.Watermark);
    }
}
