using Steelax.Toolkit.HighPerformance.Primitives;

namespace Steelax.Pufflow.Tests.Adapters;

public static partial class SpoolerTests
{
    /// <summary>
    ///     With a multi-element parking ring (<see cref="RingBuffer{T}"/>) several values are parked while the
    ///     target is full and are flushed in order once capacity returns.
    /// </summary>
    public sealed class Queue
    {
        [Fact]
        public void TryWrite_ParksMultiple_FlushInOrderOnNextWrite()
        {
            var (spool, target) = Create(new RingBuffer<int>(3), accepting: false);

            Assert.True(spool.TryWrite(1));
            Assert.True(spool.TryWrite(2));
            Assert.True(spool.TryWrite(3));
            Assert.Empty(target.Written);

            target.Accepting = true;
            Assert.True(spool.TryWrite(4));

            Assert.Equal([1, 2, 3, 4], target.Written);
        }

        [Fact]
        public void TryWrite_Backpressure_WhenRingFull()
        {
            var (spool, _) = Create(new RingBuffer<int>(2), accepting: false);

            Assert.True(spool.TryWrite(1));
            Assert.True(spool.TryWrite(2));
            Assert.False(spool.TryWrite(3));
        }

        [Fact]
        public void TryComplete_FlushesAllParked()
        {
            var (spool, target) = Create(new RingBuffer<int>(3), accepting: false);
            spool.TryWrite(1);
            spool.TryWrite(2);
            spool.TryWrite(3);

            Assert.False(spool.TryComplete());
            Assert.False(target.IsCompleted);

            target.Accepting = true;
            Assert.True(spool.TryComplete());

            Assert.True(target.IsCompleted);
            Assert.Equal([1, 2, 3], target.Written);
        }
    }
}