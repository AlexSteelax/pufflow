using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Kafka.Tests;

/// <summary>
///     Unit tests for <see cref="ComputedWatermarkProvider" />: strictly-advancing watermarks computed over a
///     raw <see cref="WatermarkProvider" />. One partial file per concern.
/// </summary>
public static partial class ComputedWatermarkProviderTests
{
    /// <summary>A deterministic watermark source over a fixed queue of raw ticks (fails fast when exhausted).</summary>
    private sealed class ManualProvider(params long[] ticks) : WatermarkProvider
    {
        private readonly Queue<long> _ticks = new(ticks);

        public override Watermark GetWatermark() => Watermark.From(_ticks.Dequeue());
    }
}
