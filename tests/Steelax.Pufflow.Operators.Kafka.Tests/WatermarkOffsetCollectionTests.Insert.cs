using Confluent.Kafka;
using Steelax.Pufflow.Progress;
using Xunit;

namespace Steelax.Pufflow.Operators.Kafka.Tests;

public static partial class WatermarkOffsetCollectionTests
{
    /// <summary>Insert semantics: sorted-insert invariants, searchability and array growth.</summary>
    public sealed class Insert
    {
        [Fact]
        public void BetweenExistingEntries_StaysSortedAndSearchable()
        {
            var store = new WatermarkOffsetCollection();

            store.Add(Watermark.From(1), Tpe("orders", 0, 1), Off(1));
            store.Add(Watermark.From(1), Tpe("orders", 4, 1), Off(2));

            store.Add(Watermark.From(1), Tpe("orders", 2, 1), Off(3)); // middle insert

            Assert.Equal(3, store.Count);
            AssertOrdered(Snapshot(store));

            // The inserted key is findable and updatable afterwards.
            store.Add(Watermark.From(2), Tpe("orders", 2, 1), Off(30));
            Assert.Equal(3, store.Count);
            Assert.Equal(new Offset(30), Lookup(store, Tpe("orders", 2, 1)));
        }

        [Fact]
        public void BeyondInitialCapacity_GrowsAndStaysSorted()
        {
            const int keys = 40;
            var store = new WatermarkOffsetCollection();

            // Insert in a shuffled order to exercise both the tail-append and middle-insert paths.
            var order = Enumerable.Range(0, keys).OrderBy(_ => Random.Shared.Next()).ToArray();

            foreach (var i in order)
                store.Add(Watermark.From(i), Tpe("orders", i, 1), Off(i * 10));

            Assert.Equal(keys, store.Count);

            var pairs = Snapshot(store);
            AssertOrdered(pairs);

            // Max-offset semantics hold after growth.
            store.Add(Watermark.From(keys), Tpe("orders", 3, 1), Off(999));
            store.Add(Watermark.From(keys + 1), Tpe("orders", 3, 1), Off(3));
            Assert.Equal(new Offset(999), Lookup(store, Tpe("orders", 3, 1)));
        }
    }
}
