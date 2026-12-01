using Steelax.Pufflow.Progress;
using Xunit;

namespace Steelax.Pufflow.Operators.Kafka.Tests;

public static partial class ComputedWatermarkProviderTests
{
    /// <summary>Watermark advancement: fresh ticks, equal ticks, forced advancement, and the <c>Last</c> state.</summary>
    public sealed class Advance
    {
        [Fact]
        public void FirstCall_ReturnsProviderTick_AndAdvancesLast()
        {
            var provider = new ComputedWatermarkProvider(new ManualProvider(5));

            var watermark = provider.GetWatermark();

            Assert.Equal(Watermark.From(5), watermark);
            Assert.Equal(Watermark.From(5), provider.Last);
        }

        [Fact]
        public void FreshTick_AdvancesLast()
        {
            var provider = new ComputedWatermarkProvider(new ManualProvider(5, 9));

            _ = provider.GetWatermark();
            var watermark = provider.GetWatermark();

            Assert.Equal(Watermark.From(9), watermark);
            Assert.Equal(Watermark.From(9), provider.Last);
        }

        [Fact]
        public void EqualTick_WithoutAdvance_ReturnsSameTick_KeepsLast()
        {
            var provider = new ComputedWatermarkProvider(new ManualProvider(5, 5));

            _ = provider.GetWatermark();
            var watermark = provider.GetWatermark();

            Assert.Equal(Watermark.From(5), watermark);
            Assert.Equal(Watermark.From(5), provider.Last);
        }

        [Fact]
        public void EqualTick_WithAdvance_ReturnsStrictlyNewer()
        {
            var provider = new ComputedWatermarkProvider(new ManualProvider(5, 5));

            _ = provider.GetWatermark();
            var watermark = provider.GetWatermark(canAdvance: true);

            Assert.Equal(Watermark.From(6), watermark);
            Assert.Equal(Watermark.From(6), provider.Last);
        }

        [Fact]
        public void GetWatermarkOut_ReportsAdvance_OnFreshTick()
        {
            var provider = new ComputedWatermarkProvider(new ManualProvider(5, 9));

            var first = provider.GetWatermark(out var advanced);
            Assert.True(advanced);
            Assert.Equal(Watermark.From(5), first);

            var second = provider.GetWatermark(out advanced);
            Assert.True(advanced);
            Assert.Equal(Watermark.From(9), second);
        }

        [Fact]
        public void GetWatermarkOut_ReportsNoAdvance_OnEqualTick()
        {
            var provider = new ComputedWatermarkProvider(new ManualProvider(5, 5));

            _ = provider.GetWatermark(out _);
            var watermark = provider.GetWatermark(out var advanced);

            Assert.False(advanced);
            Assert.Equal(Watermark.From(5), watermark);
            Assert.Equal(Watermark.From(5), provider.Last);
        }

        [Fact]
        public void FrozenProvider_WithForcedAdvance_RepeatsLastPlusOne()
        {
            // Documented edge: with a frozen raw source, the forced advance produces the same _last+1 value
            // on every call — it is not strictly increasing.
            var provider = new ComputedWatermarkProvider(new ManualProvider(5, 5, 5));

            _ = provider.GetWatermark();
            var first = provider.GetWatermark(canAdvance: true);
            var second = provider.GetWatermark(canAdvance: true);

            Assert.Equal(Watermark.From(6), first);
            Assert.Equal(first, second);
        }
    }
}
