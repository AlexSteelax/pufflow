namespace Steelax.Pufflow.Tests.Adapters;

public static partial class SpoolerTests
{
    /// <summary>
    ///     Tests for <see cref="Spooler{T, TProducator, TBuffer}.Flush"/> and
    ///     <see cref="Spooler{T, TProducator, TBuffer}.HasCapacity"/>: the flush-only operation (parked values pushed
    ///     into the target as capacity allows) and the parking-buffer capacity query (independent of the completion
    ///     state — the terminal state is detected through <see cref="Spooler{T, TProducator, TBuffer}.TryWrite"/>).
    /// </summary>
    public sealed class Flush
    {
        [Fact]
        public void HasCapacity_TrueWhenBufferEmpty()
        {
            var (spool, _) = Create();
            Assert.True(spool.HasCapacity);
        }

        [Fact]
        public void HasCapacity_FalseWhenBufferFull()
        {
            var (spool, _) = Create(accepting: false);
            Assert.True(spool.TryWrite(1));   // parked — buffer full
            Assert.False(spool.HasCapacity);
        }

        [Fact]
        public void HasCapacity_TrueAfterCompletion_WhenBufferEmpty()
        {
            // HasCapacity reports the parking-buffer capacity only — it does not depend on the completion state.
            var (spool, target) = Create();
            Assert.True(spool.TryComplete());
            Assert.True(target.IsCompleted);

            Assert.True(spool.HasCapacity);
        }

        [Fact]
        public void Flush_DrainsParkedValues_ThenHasCapacity()
        {
            var (spool, target) = Create(accepting: false);
            Assert.True(spool.TryWrite(1));   // parked
            Assert.False(spool.HasCapacity);

            target.Accepting = true;
            spool.Flush();

            Assert.Equal([1], target.Written);
            Assert.True(spool.HasCapacity);
        }

        [Fact]
        public void Flush_WhenTargetRejects_KeepsParkedValue()
        {
            var (spool, target) = Create(accepting: false);
            Assert.True(spool.TryWrite(1));   // parked

            spool.Flush();                     // target still rejects

            Assert.Empty(target.Written);
            Assert.False(spool.HasCapacity);
        }

        [Fact]
        public void Flush_IsNoOpAfterCompletion()
        {
            var (spool, _) = Create();
            Assert.True(spool.TryComplete());

            // Flush carries no completion guard: after completion it is a no-op.
            spool.Flush();
        }
    }
}
