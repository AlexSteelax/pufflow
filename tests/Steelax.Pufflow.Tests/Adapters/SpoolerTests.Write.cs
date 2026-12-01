namespace Steelax.Pufflow.Tests.Adapters;

public static partial class SpoolerTests
{
    public sealed partial class Write
    {
        [Fact]
        public void TryWrite_DeliversDirectlyWhenTargetAccepts()
        {
            var (spool, target) = Create();

            Assert.True(spool.TryWrite(1));

            Assert.Equal([1], target.Written);
        }

        [Fact]
        public void TryWrite_ParksWhenFull_ThenFlushesOnNextWrite()
        {
            var (spool, target) = Create(accepting: false);

            Assert.True(spool.TryWrite(1));
            Assert.Empty(target.Written);

            target.Accepting = true;
            Assert.True(spool.TryWrite(2));

            Assert.Equal([1, 2], target.Written);
        }

        [Fact]
        public void TryWrite_Backpressure_WhenBufferFull()
        {
            var (spool, _) = Create(accepting: false);

            Assert.True(spool.TryWrite(1));
            Assert.False(spool.TryWrite(2));
        }

        [Fact]
        public void TryWrite_AfterCompletion_Throws()
        {
            var (spool, _) = Create();
            spool.TryComplete();

            Assert.Throws<InvalidOperationException>(() => spool.TryWrite(1));
        }
    }
}