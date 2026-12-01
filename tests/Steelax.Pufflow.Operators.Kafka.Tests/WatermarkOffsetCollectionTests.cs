using Confluent.Kafka;
using Xunit;

namespace Steelax.Pufflow.Operators.Kafka.Tests;

/// <summary>
///     Unit tests for the Kafka progress window <see cref="WatermarkOffsetCollection" />: aggregation semantics
///     (max offset per key, max watermark), key-space handling (epoch, null epoch, multiple topics),
///     the allocation-free enumerator, and the sorted-index invariants (binary search / insert / growth).
///     One partial file per concern.
/// </summary>
public static partial class WatermarkOffsetCollectionTests
{
    private static TopicPartitionEpoch Tpe(string topic, int partition, int? leaderEpoch) =>
        new(topic, new Partition(partition), leaderEpoch);

    private static Offset Off(long value) => new(value);

    /// <summary>Materializes the window's (key, offset) pairs in enumeration order.</summary>
    private static KeyValuePair<TopicPartitionEpoch, Offset>[] Snapshot(WatermarkOffsetCollection offsetCollection)
    {
        var result = new List<KeyValuePair<TopicPartitionEpoch, Offset>>();

        foreach (var (tpe, offset) in offsetCollection)
            result.Add(new(tpe, offset));

        return result.ToArray();
    }

    private static int KeyCompare(TopicPartitionEpoch x, TopicPartitionEpoch y)
    {
        var compare = x.Partition.Value.CompareTo(y.Partition.Value);

        if (compare != 0)
            return compare;

        compare = (x.LeaderEpoch ?? -1).CompareTo(y.LeaderEpoch ?? -1);

        return compare != 0 ? compare : string.CompareOrdinal(x.Topic, y.Topic);
    }

    private static readonly Comparison<KeyValuePair<TopicPartitionEpoch, Offset>> ByKey =
        (x, y) => KeyCompare(x.Key, y.Key);

    /// <summary>Gets the offset of the single pair of a one-entry window.</summary>
    private static Offset Single(WatermarkOffsetCollection offsetCollection)
    {
        var pairs = Snapshot(offsetCollection);
        Assert.Single(pairs);
        return pairs[0].Value;
    }

    private static Offset Lookup(WatermarkOffsetCollection offsetCollection, TopicPartitionEpoch key)
    {
        foreach (var (tpe, offset) in offsetCollection)
        {
            if (tpe == key)
                return offset;
        }

        Assert.Fail($"key {key} is not present in the window");
        return default;
    }

    private static void AssertOrdered(KeyValuePair<TopicPartitionEpoch, Offset>[] pairs)
    {
        for (var i = 1; i < pairs.Length; i++)
            Assert.True(
                KeyCompare(pairs[i - 1].Key, pairs[i].Key) < 0,
                $"pairs[{i - 1}] ({pairs[i - 1].Key}) must sort before pairs[{i}] ({pairs[i].Key})");
    }
}
