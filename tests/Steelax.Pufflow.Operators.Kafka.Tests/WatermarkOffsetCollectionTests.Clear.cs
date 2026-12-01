using Confluent.Kafka;
using Steelax.Pufflow.Progress;
using Xunit;

namespace Steelax.Pufflow.Operators.Kafka.Tests;

public static partial class WatermarkOffsetCollectionTests
{
    /// <summary>Clear semantics: state reset, slot reactivation and reuse across window cycles.</summary>
    public sealed class Clear
    {
        [Fact]
        public void ResetsStateAndAllowsReuse()
        {
            var store = new WatermarkOffsetCollection();
            store.Add(Watermark.From(5), Tpe("orders", 0, 1), Off(10));

            store.Clear();

            Assert.True(store.IsEmpty);
            Assert.Equal(0, store.Count);
            Assert.Equal(Watermark.Nothing, store.Watermark);

            // The window must be reusable after a clear (ring of windows).
            store.Add(Watermark.From(7), Tpe("orders", 0, 1), Off(20));
            Assert.Equal(Off(20), Single(store));
            Assert.Equal(Watermark.From(7), store.Watermark);
        }

        [Fact]
        public void ThenReAddSubset_CountsAndEnumeratesOnlyActive()
        {
            var store = new WatermarkOffsetCollection();

            store.Add(Watermark.From(1), Tpe("orders", 0, 1), Off(10));
            store.Add(Watermark.From(2), Tpe("orders", 1, 1), Off(20));
            store.Add(Watermark.From(3), Tpe("orders", 2, 1), Off(30));

            store.Clear();

            // Only two of the three keys reappear in the next window.
            store.Add(Watermark.From(4), Tpe("orders", 0, 1), Off(40));
            store.Add(Watermark.From(5), Tpe("orders", 2, 1), Off(50));

            Assert.Equal(2, store.Count);
            Assert.Equal(Watermark.From(5), store.Watermark);

            var pairs = Snapshot(store);
            Assert.Equal(2, pairs.Length);
            Assert.Equal(Tpe("orders", 0, 1), pairs[0].Key);
            Assert.Equal(Off(40), pairs[0].Value);
            Assert.Equal(Tpe("orders", 2, 1), pairs[1].Key);
            Assert.Equal(Off(50), pairs[1].Value);
        }

        [Fact]
        public void ThenReAddExistingKeys_ReactivateSlotsWithFreshMaxPerWindow()
        {
            var store = new WatermarkOffsetCollection();
            var key = Tpe("orders", 0, 1);

            store.Add(Watermark.From(1), key, Off(100));
            store.Clear();

            // The reactivated slot starts a fresh window: a lower offset wins again (max semantics per window).
            store.Add(Watermark.From(2), key, Off(5));
            Assert.Equal(Off(5), Single(store));

            store.Add(Watermark.From(3), key, Off(7));
            store.Add(Watermark.From(4), key, Off(3));
            Assert.Equal(Off(7), Single(store));
            Assert.Equal(1, store.Count);
        }

        [Fact]
        public void ThenInsertNewKeyBetweenStaleSlots_StaysOrderedAndSearchable()
        {
            var store = new WatermarkOffsetCollection();

            store.Add(Watermark.From(1), Tpe("orders", 0, 1), Off(1));
            store.Add(Watermark.From(1), Tpe("orders", 4, 1), Off(2));

            store.Clear();

            // A new (never seen) key is inserted between the stale slots; the stale one stays inactive.
            store.Add(Watermark.From(2), Tpe("orders", 2, 1), Off(3));
            store.Add(Watermark.From(2), Tpe("orders", 0, 1), Off(10));

            Assert.Equal(2, store.Count);

            var pairs = Snapshot(store);
            AssertOrdered(pairs);
            Assert.Equal(Tpe("orders", 0, 1), pairs[0].Key);
            Assert.Equal(Tpe("orders", 2, 1), pairs[1].Key);

            // Reactivated and inserted keys are findable and updatable afterwards.
            store.Add(Watermark.From(3), Tpe("orders", 2, 1), Off(42));
            store.Add(Watermark.From(3), Tpe("orders", 4, 1), Off(50));

            Assert.Equal(3, store.Count);
            Assert.Equal(new Offset(50), Lookup(store, Tpe("orders", 4, 1)));
            Assert.Equal(new Offset(42), Lookup(store, Tpe("orders", 2, 1)));
        }

        [Fact]
        public void MultipleCycles_SaturationReusesSlots()
        {
            var store = new WatermarkOffsetCollection();
            var keys = Enumerable.Range(0, 10).Select(p => Tpe("orders", p, 1)).ToArray();

            // First cycle: pure inserts.
            foreach (var key in keys)
                store.Add(Watermark.From(1), key, Off(1));

            Assert.Equal(keys.Length, store.Count);

            for (var cycle = 0; cycle < 3; cycle++)
            {
                store.Clear();
                Assert.True(store.IsEmpty);
                Assert.Equal(0, store.Count);
                Assert.Equal(Watermark.Nothing, store.Watermark);

                // Second and later cycles: all slots reactivate without growth.
                foreach (var key in keys)
                    store.Add(Watermark.From(cycle + 2), key, Off((cycle + 1) * 100));

                Assert.Equal(keys.Length, store.Count);
                AssertOrdered(Snapshot(store));

                foreach (var key in keys)
                    Assert.Equal(new Offset((cycle + 1) * 100), Lookup(store, key));
            }
        }
    }
}
