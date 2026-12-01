using Steelax.Pufflow.Progress;
using Xunit;

namespace Steelax.Pufflow.Operators.Kafka.Tests;

public static partial class WatermarkOffsetCollectionTests
{
    /// <summary>Enumerator semantics: allocation-free ordering and null leader-epoch round-tripping.</summary>
    public sealed class Enumerator
    {
        [Fact]
        public void YieldsPairsInKeyOrder_PartitionEpochTopic()
        {
            var store = new WatermarkOffsetCollection();

            store.Add(Watermark.From(1), Tpe("users", 2, 1), Off(1));
            store.Add(Watermark.From(1), Tpe("orders", 0, 1), Off(2));
            store.Add(Watermark.From(1), Tpe("orders", 1, 2), Off(3));
            store.Add(Watermark.From(1), Tpe("orders", 1, 1), Off(4));
            store.Add(Watermark.From(1), Tpe("orders", 0, null), Off(5));

            var pairs = Snapshot(store);

            Assert.Equal(5, pairs.Length);
            AssertOrdered(pairs);
            Assert.Equal(Tpe("orders", 0, null), pairs[0].Key);
        }

        [Fact]
        public void RoundTripsNullLeaderEpoch()
        {
            var store = new WatermarkOffsetCollection();
            store.Add(Watermark.From(1), Tpe("orders", 3, null), Off(7));

            var (tpe, offset) = Assert.Single(Snapshot(store));
            Assert.Null(tpe.LeaderEpoch);
            Assert.Equal(Off(7), offset);
        }

        [Fact]
        public void EmptyStore_YieldsNothing()
        {
            var store = new WatermarkOffsetCollection();

            Assert.Empty(Snapshot(store));
        }
    }
}
