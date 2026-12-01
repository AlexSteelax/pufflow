using Confluent.Kafka;
using Steelax.Pufflow.Progress;
using Xunit;

namespace Steelax.Pufflow.Operators.Kafka.Tests;

public static partial class WatermarkOffsetCollectionTests
{
    /// <summary>Add semantics: max offset per key, max watermark, epoch and topic key-space handling.</summary>
    public sealed class Add
    {
        [Fact]
        public void NewKeys_AppendsEntriesAndTracksCount()
        {
            var store = new WatermarkOffsetCollection();

            Assert.True(store.IsEmpty);
            Assert.Equal(0, store.Count);

            store.Add(Watermark.From(1), Tpe("orders", 0, 1), Off(100));
            store.Add(Watermark.From(2), Tpe("orders", 1, 1), Off(200));

            Assert.False(store.IsEmpty);
            Assert.Equal(2, store.Count);
            Assert.Equal(Watermark.From(2), store.Watermark);
        }

        [Fact]
        public void SameKey_TakesMaximumOffset()
        {
            var store = new WatermarkOffsetCollection();
            var key = Tpe("orders", 0, 1);

            store.Add(Watermark.From(1), key, Off(10));
            store.Add(Watermark.From(2), key, Off(5)); // lower — ignored
            store.Add(Watermark.From(3), key, Off(7)); // still below 10
            store.Add(Watermark.From(4), key, Off(42)); // new max

            Assert.Equal(1, store.Count);
            Assert.Equal(new Offset(42), Lookup(store, key));
        }

        [Fact]
        public void SameKeyWithHigherAndLower_KeepsMax()
        {
            var store = new WatermarkOffsetCollection();
            var key = Tpe("orders", 0, 1);

            store.Add(Watermark.From(1), key, Off(5));
            Assert.Equal(Off(5), Single(store));

            store.Add(Watermark.From(2), key, Off(9));
            Assert.Equal(Off(9), Single(store));

            store.Add(Watermark.From(3), key, Off(2));
            Assert.Equal(Off(9), Single(store));
        }

        [Fact]
        public void SameKey_IgnoredOffset_StillAdvancesWatermark()
        {
            var store = new WatermarkOffsetCollection();
            var key = Tpe("orders", 0, 1);

            store.Add(Watermark.From(5), key, Off(100));
            store.Add(Watermark.From(9), key, Off(3)); // the offset is ignored, the watermark still advances

            Assert.Equal(Watermark.From(9), store.Watermark);
            Assert.Equal(Off(100), Single(store));
        }

        [Fact]
        public void SameTopicAndPartition_DifferentEpochs_AreDistinctKeys()
        {
            var store = new WatermarkOffsetCollection();

            store.Add(Watermark.From(1), Tpe("orders", 0, 1), Off(100));
            store.Add(Watermark.From(2), Tpe("orders", 0, 2), Off(200));

            Assert.Equal(2, store.Count);
        }

        [Fact]
        public void NullEpoch_IsDistinctFromNumberedEpoch()
        {
            var store = new WatermarkOffsetCollection();

            store.Add(Watermark.From(1), Tpe("orders", 0, null), Off(100));
            store.Add(Watermark.From(1), Tpe("orders", 0, 0), Off(200));

            Assert.Equal(2, store.Count);
        }

        [Fact]
        public void Watermark_IsMaximumOfSeenWatermarks()
        {
            var store = new WatermarkOffsetCollection();

            store.Add(Watermark.From(5), Tpe("orders", 0, 1), Off(1));
            store.Add(Watermark.From(1), Tpe("orders", 1, 1), Off(2));
            store.Add(Watermark.From(3), Tpe("orders", 2, 1), Off(3));

            Assert.Equal(Watermark.From(5), store.Watermark);
        }

        [Fact]
        public void DifferentTopics_SamePartitionAndEpoch_TieBreaksByTopic()
        {
            var store = new WatermarkOffsetCollection();

            store.Add(Watermark.From(1), Tpe("orders", 0, 1), Off(1));
            store.Add(Watermark.From(1), Tpe("users", 0, 1), Off(2));

            Assert.Equal(2, store.Count);

            var pairs = Snapshot(store);
            AssertOrdered(pairs);
            Assert.Equal("orders", pairs[0].Key.Topic);
            Assert.Equal("users", pairs[1].Key.Topic);
        }
    }
}
