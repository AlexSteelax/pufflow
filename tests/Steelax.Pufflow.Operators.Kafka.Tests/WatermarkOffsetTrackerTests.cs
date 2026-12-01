using Confluent.Kafka;
using Steelax.Pufflow.Operators.Kafka.Tests.Common;

namespace Steelax.Pufflow.Operators.Kafka.Tests;

/// <summary>
///     Unit tests for <see cref="WatermarkOffsetTracker" />: window-pool rotation
///     (<see cref="WatermarkOffsetTracker.TakeWindow" /> / <see cref="WatermarkOffsetTracker.NextWindow" />)
///     and confirmed-window flushing (<see cref="WatermarkOffsetTracker.WriteTo" />). One partial file per concern.
/// </summary>
public static partial class WatermarkOffsetTrackerTests
{
    private static TopicPartitionEpoch Tpe(string topic, int partition, int? leaderEpoch) =>
        new(topic, new Partition(partition), leaderEpoch);

    private static Offset Off(long value) => new(value);

    /// <summary>
    ///     A <see cref="TestConsumer{TKey,TValue}" /> that records every <c>StoreOffset</c> call, so tests can
    ///     assert exactly which (topic, partition, offset, epoch) tuples were handed to the consumer.
    /// </summary>
    private sealed class RecordingConsumer : TestConsumer<string, string>
    {
        public RecordingConsumer() : base(timeProvider: null)
        {
        }

        public List<TopicPartitionOffset> Stored { get; } = [];

        public override void StoreOffset(TopicPartitionOffset offset)
        {
            Stored.Add(offset);
            base.StoreOffset(offset);
        }
    }
}
