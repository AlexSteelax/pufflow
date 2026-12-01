using Steelax.Pufflow.Progress;
using Xunit;

namespace Steelax.Pufflow.Operators.Kafka.Tests;

public static partial class WatermarkOffsetTrackerTests
{
    /// <summary>Confirmed-window flushing: StoreOffset per entry, barrier stop, multi-window drain and reuse.</summary>
    public sealed class Flush
    {
        [Fact]
        public void WriteTo_EmptyPool_StoresNothing()
        {
            var tracker = new WatermarkOffsetTracker(4);
            using var consumer = new RecordingConsumer();

            tracker.WriteTo(Watermark.From(100), consumer);

            Assert.Empty(consumer.Stored);
        }

        [Fact]
        public void WriteTo_StoresConfirmedWindows_StopsAtBarrier()
        {
            var tracker = new WatermarkOffsetTracker(4);
            using var consumer = new RecordingConsumer();

            ref var first = ref tracker.TakeWindow(out _);
            first.Add(Watermark.From(10), Tpe("t", 0, 1), Off(100));
            Assert.True(tracker.NextWindow());

            ref var second = ref tracker.TakeWindow(out _);
            second.Add(Watermark.From(50), Tpe("t", 1, 1), Off(200));

            // The progress reaches the first window but not the second — only the first is stored.
            tracker.WriteTo(Watermark.From(30), consumer);

            var stored = Assert.Single(consumer.Stored);
            Assert.Equal("t", stored.Topic);
            Assert.Equal(0, stored.Partition.Value);
            Assert.Equal(100, stored.Offset.Value);
            Assert.Equal(1, stored.LeaderEpoch);

            // The progress crosses the second window — the remaining window flushes.
            tracker.WriteTo(Watermark.From(60), consumer);
            Assert.Equal(2, consumer.Stored.Count);
            Assert.Equal(200, consumer.Stored[1].Offset.Value);
        }

        [Fact]
        public void WriteTo_FlushesMultipleWindows_InOneCall()
        {
            var tracker = new WatermarkOffsetTracker(4);
            using var consumer = new RecordingConsumer();

            ref var first = ref tracker.TakeWindow(out _);
            first.Add(Watermark.From(10), Tpe("t", 0, 1), Off(100));
            Assert.True(tracker.NextWindow());

            ref var second = ref tracker.TakeWindow(out _);
            second.Add(Watermark.From(20), Tpe("t", 1, 1), Off(200));
            Assert.True(tracker.NextWindow());

            ref var third = ref tracker.TakeWindow(out _);
            third.Add(Watermark.From(30), Tpe("t", 2, 1), Off(300));

            tracker.WriteTo(Watermark.From(100), consumer);

            Assert.Equal(new long[] { 100, 200, 300 }, consumer.Stored.Select(static s => s.Offset.Value).ToArray());
            Assert.Equal(new int[] { 0, 1, 2 }, consumer.Stored.Select(static s => s.Partition.Value).ToArray());
        }

        [Fact]
        public void WriteTo_PreservesNullLeaderEpoch()
        {
            var tracker = new WatermarkOffsetTracker(4);
            using var consumer = new RecordingConsumer();

            ref var first = ref tracker.TakeWindow(out _);
            first.Add(Watermark.From(10), Tpe("t", 0, null), Off(100));

            tracker.WriteTo(Watermark.From(100), consumer);

            var stored = Assert.Single(consumer.Stored);
            Assert.Null(stored.LeaderEpoch);
        }

        [Fact]
        public void WriteTo_ReusesSlots_AfterFullFlush()
        {
            var tracker = new WatermarkOffsetTracker(4);
            using var consumer = new RecordingConsumer();

            ref var first = ref tracker.TakeWindow(out _);
            first.Add(Watermark.From(10), Tpe("t", 0, 1), Off(100));

            tracker.WriteTo(Watermark.From(100), consumer);
            Assert.Single(consumer.Stored);

            // The pool is empty again — a fresh window is created and flushed.
            ref var second = ref tracker.TakeWindow(out var created);
            Assert.True(created);
            second.Add(Watermark.From(20), Tpe("t", 1, 1), Off(200));

            tracker.WriteTo(Watermark.From(200), consumer);
            Assert.Equal(2, consumer.Stored.Count);
            Assert.Equal(200, consumer.Stored[1].Offset.Value);
        }
    }
}
