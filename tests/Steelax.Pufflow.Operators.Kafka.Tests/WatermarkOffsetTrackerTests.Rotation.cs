using Steelax.Pufflow.Progress;
using Xunit;

namespace Steelax.Pufflow.Operators.Kafka.Tests;

public static partial class WatermarkOffsetTrackerTests
{
    /// <summary>Window-pool rotation: first-window creation and <see cref="WatermarkOffsetTracker.NextWindow" /> transitions.</summary>
    public sealed class Rotation
    {
        [Fact]
        public void TakeWindow_CreatesFirstWindow_ThenReturnsIt()
        {
            var tracker = new WatermarkOffsetTracker(4);

            ref var first = ref tracker.TakeWindow(out var newWindow);
            Assert.True(newWindow);
            Assert.True(first.IsEmpty);

            first.Add(Watermark.From(1), Tpe("t", 0, 1), Off(10));

            // The same (last) window is handed out again, carrying the recorded data.
            ref var again = ref tracker.TakeWindow(out newWindow);
            Assert.False(newWindow);
            Assert.Equal(Watermark.From(1), again.Watermark);
        }

        [Fact]
        public void NextWindow_WithNoWindows_CreatesFirst()
        {
            var tracker = new WatermarkOffsetTracker(4);

            Assert.True(tracker.NextWindow());

            ref var window = ref tracker.TakeWindow(out var created);
            Assert.False(created);
            Assert.True(window.IsEmpty);
        }

        [Fact]
        public void NextWindow_EmptyTail_DoesNotAdvance()
        {
            var tracker = new WatermarkOffsetTracker(4);

            ref var first = ref tracker.TakeWindow(out _);
            first.Add(Watermark.From(5), Tpe("t", 0, 1), Off(10));

            Assert.True(tracker.NextWindow()); // closes the data window, opens an empty tail

            Assert.False(tracker.NextWindow()); // the empty tail refuses to rotate

            // New data keeps landing in the empty tail, not a third window.
            ref var tail = ref tracker.TakeWindow(out var created);
            Assert.False(created);
            tail.Add(Watermark.From(7), Tpe("t", 0, 1), Off(20));

            Assert.True(tracker.NextWindow()); // the tail is non-empty now — it rotates
        }

        [Fact]
        public void NextWindow_PoolFull_ConsolidatesIntoLast()
        {
            var tracker = new WatermarkOffsetTracker(2);

            ref var first = ref tracker.TakeWindow(out _);
            first.Add(Watermark.From(1), Tpe("t", 0, 1), Off(10));
            Assert.True(tracker.NextWindow()); // two active windows

            ref var second = ref tracker.TakeWindow(out _);
            second.Add(Watermark.From(2), Tpe("t", 0, 1), Off(20));

            Assert.False(tracker.NextWindow()); // the pool is full — consolidation

            // New data keeps landing in the last (second) window.
            ref var again = ref tracker.TakeWindow(out var created);
            Assert.False(created);
            again.Add(Watermark.From(3), Tpe("t", 0, 1), Off(30));

            Assert.Equal(Watermark.From(3), again.Watermark);
        }
    }
}
