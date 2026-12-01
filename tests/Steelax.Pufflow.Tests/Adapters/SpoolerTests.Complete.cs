namespace Steelax.Pufflow.Tests.Adapters;

public static partial class SpoolerTests
{
    public sealed partial class Complete
    {
        [Fact]
        public void TryComplete_Empty_CompletesTarget()
        {
            var (spool, target) = Create();

            Assert.True(spool.TryComplete());

            Assert.True(target.IsCompleted);
        }

        [Fact]
        public void TryComplete_DeferredWhileFlushing()
        {
            var (spool, target) = Create(accepting: false);
            spool.TryWrite(1);

            Assert.False(spool.TryComplete());
            Assert.False(target.IsCompleted);

            target.Accepting = true;
            Assert.True(spool.TryComplete());

            Assert.True(target.IsCompleted);
            Assert.Equal([1], target.Written);
        }

        [Fact]
        public void TryComplete_ReportsDone_WhenAlreadyCompleted()
        {
            var (spool, target) = Create();

            Assert.True(spool.TryComplete());
            Assert.True(spool.TryComplete());

            Assert.True(target.IsCompleted);
        }

        [Fact]
        public void TryComplete_WithException_SkipsFlushingParkedValues()
        {
            var (spool, target) = Create(accepting: false);
            Assert.True(spool.TryWrite(1));
            Assert.Empty(target.Written);

            var ex = new InvalidOperationException("boom");

            // A fault aborts the stream: parked values are abandoned, the target is completed with the error.
            Assert.True(spool.TryComplete(ex));

            Assert.True(target.IsCompleted);
            Assert.Same(ex, target.Completion);
            Assert.Empty(target.Written);
        }

        [Fact]
        public void TryComplete_AfterFault_TryWriteThrows()
        {
            var (spool, _) = Create(accepting: false);
            Assert.True(spool.TryWrite(1));
            Assert.True(spool.TryComplete(new InvalidOperationException("boom")));

            Assert.Throws<InvalidOperationException>(() => spool.TryWrite(2));
        }

        [Fact]
        public void TryComplete_WithException_TargetAlreadyTerminated_Throws()
        {
            var (spool, target) = Create();

            // The target is terminated behind the spool's back — the fault path cannot honor completion.
            Assert.True(target.TryComplete(new InvalidOperationException("external")));

            var ex = new InvalidOperationException("boom");
            Assert.Throws<NotSupportedException>(() => spool.TryComplete(ex));
        }

        [Fact]
        public void TryComplete_ThrowingTarget_CompletesWithFlushError()
        {
            var (spool, target) = Create(accepting: false);
            Assert.True(spool.TryWrite(1));

            var flushError = new InvalidOperationException("flush boom");
            target.ThrowOnWrite = flushError;

            // The flush throw is converted into the target's completion error, not swallowed.
            Assert.True(spool.TryComplete());

            Assert.True(target.IsCompleted);
            Assert.Same(flushError, target.Completion);
            Assert.Empty(target.Written);
        }

        [Fact]
        public void TryComplete_AlreadyTerminatedTarget_ReturnsFalse()
        {
            var (spool, target) = Create();
            Assert.True(target.TryComplete(new InvalidOperationException("external")));

            // The graceful path never throws: a refusal to complete is backpressure to retry, not a terminal
            // error (for Conduit-backed targets completion is idempotent, so this false is transient-only).
            Assert.False(spool.TryComplete());
        }
    }
}