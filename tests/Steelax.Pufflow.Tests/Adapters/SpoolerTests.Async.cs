namespace Steelax.Pufflow.Tests.Adapters;

public static partial class SpoolerTests
{
    /// <summary>
    ///     Smoke test: the completed flush path is mixed in from the sync spool (full coverage lives in
    ///     <see cref="SpoolerTests"/>).
    /// </summary>
    public sealed partial class Complete
    {
        [Fact]
        public void TryComplete_DeferredUntilFlushed()
        {
            var (spool, channel) = CreateAwaitable();
            var reader = channel.GetReader();

            Assert.True(spool.TryWrite(1));
            Assert.True(spool.TryWrite(2));   // parked

            Assert.False(spool.TryComplete());   // target full — retry
            Assert.True(reader.TryRead(out var first));
            Assert.Equal(1, first);

            Assert.True(spool.TryComplete());    // flushed + completed
            Assert.True(reader.TryRead(out var second));
            Assert.Equal(2, second);
            Assert.False(reader.TryRead(out _));
            Assert.True(reader.IsCompleted);
        }
    }
    
    /// <summary>
    ///     The async member added by the <see cref="Pufflow.Adapters.AsyncSpooler{T,TBuffer}"/> mixin:
    ///     write-capacity waiting over the underlying push target.
    /// </summary>
    public sealed class Wait
    {
        [Fact]
        public async Task WaitToWriteAsync_ResolvesWhenCapacityFrees()
        {
            var (spool, channel) = CreateAwaitable();
            var reader = channel.GetReader();

            Assert.True(spool.TryWrite(1));   // fill capacity 1

            var wait = spool.WaitToWriteAsync();
            Assert.False(wait.IsCompleted);

            Assert.True(reader.TryRead(out _));   // free capacity
            Assert.True(await wait);
        }

        [Fact]
        public async Task WaitToWriteAsync_ReturnsFalse_AfterCompletion()
        {
            var (spool, channel) = CreateAwaitable();
            channel.GetWriter().TryComplete();

            Assert.False(await spool.WaitToWriteAsync());
        }
    }
    
    /// <summary>
    ///     Smoke test: the <see cref="Spooler{T, TProducator, TBuffer}"/> members are mixed in correctly
    ///     (full coverage lives in <see cref="SpoolerTests"/> over the sync spool).
    /// </summary>
    public sealed partial class Write
    {
        [Fact]
        public void TryWrite_DeliversWhenCapacity()
        {
            var (spool, channel) = CreateAwaitable();
            var reader = channel.GetReader();

            Assert.True(spool.TryWrite(1));

            Assert.True(reader.TryRead(out var value));
            Assert.Equal(1, value);
        }
    }
}