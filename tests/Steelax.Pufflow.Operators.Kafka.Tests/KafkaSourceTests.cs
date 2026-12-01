using Steelax.Pufflow.Operators.Kafka.Tests.Common;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Kafka.Tests;

/// <summary>
///     Unit tests for <see cref="KafkaSource{TKey,TValue}" /> driven by an in-memory
///     <see cref="TestConsumer{TKey,TValue}" /> (no Kafka container). The Kafka source is an infinite
///     push source, so the tests end the stream deterministically via
///     <see cref="TestChannelCompletedException" /> and drain the result through
///     <see cref="ReadOnlyQueue{T}" />. One partial file per concern.
/// </summary>
public static partial class KafkaSourceTests
{
    private const int TimeoutMs = 10_000;

    private static KafkaSourceOptions DefaultOptions() => new(TimeSpan.FromMilliseconds(20))
    {
        WindowSize = 4,
        WindowLifetime = TimeSpan.FromMilliseconds(30),
        EmergencyCapacity = 16,
        ProgressInterval = TimeSpan.FromMilliseconds(20),
        IdleDueTime = TimeSpan.FromMilliseconds(40)
    };

    private static KafkaSourceOptions BlockedOptions() => DefaultOptions() with { EmergencyCapacity = 2 };

    /// <summary>A deterministic watermark source: every call returns a strictly-newer tick.</summary>
    private sealed class TestWatermarkProvider : WatermarkProvider
    {
        private long _value = Watermark.NothingValue;

        public override Watermark GetWatermark() => Watermark.From(Interlocked.Increment(ref _value));
    }

    private static async Task WaitUntilAsync(Func<bool> condition, CancellationToken cancellationToken)
    {
        while (!condition())
            await Task.Delay(10, cancellationToken);
    }
}
