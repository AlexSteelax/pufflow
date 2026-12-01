using System.Threading.Channels;

namespace Steelax.Pufflow.Tests;

// ReSharper disable AccessToDisposedClosure

public static partial class AsyncConsumatorByEnumeratorTests
{
    /// <summary>
    ///     The pull path: ready values are read through <see cref="IAsyncConsumator{T}.TryRead"/>, and
    ///     source completion elevates <see cref="IAsyncConsumator{T}.IsCompleted"/>.
    /// </summary>
    public sealed class Reading
    {
        [Fact(Timeout = TimeoutMs)]
        public async Task Reads_ReadyValues_AndIsNotCompleted_WhileDataPending()
        {
            var (channel, consumator) = Create(TestContext.Current.CancellationToken);

            Assert.True(channel.TryWrite(1));
            Assert.True(channel.TryWrite(2));
            Assert.True(channel.TryWrite(3));

            var task = Task.Run(() => ConsumeAllAsync(consumator));

            // Values are ready but not drained: the stream is not completed yet.
            Assert.False(consumator.IsCompleted);

            channel.TryComplete();

            var (_, _, result) = await task.WaitAsync(TestContext.Current.CancellationToken);

            Assert.Equal([1, 2, 3], result);
            Assert.True(consumator.IsCompleted);

            await consumator.DisposeAsync();
        }

        [Theory(Timeout = TimeoutMs)]
        [InlineData(5, 0)]
        [InlineData(5, 100)]
        public async Task CompletingSource_ElevatesIsCompleted_AndWaitToReadReturnsFalse(int count, int delay)
        {
            var (channel, consumator) = Create(TestContext.Current.CancellationToken);

            var write = Task.Run(() => WriteManyAsync(channel, count, delay), TestContext.Current.CancellationToken);
            var read = Task.Run(() => ConsumeAllAsync(consumator));

            var (spins, waiters, result) = await read.WaitAsync(TestContext.Current.CancellationToken);

            await write.WaitAsync(TestContext.Current.CancellationToken);

            Assert.Equal([1, 2, 3, 4, 5], result);
            Assert.True(consumator.IsCompleted);
            Assert.False(await consumator.WaitToReadAsync());

            await consumator.DisposeAsync();
        }

        [Fact]
        public async Task EmptySource_CompletesImmediately_AndWaitToReadReturnsFalse()
        {
            var channel = Channel.CreateUnbounded<int>();
            channel.Writer.TryComplete();

            var consumator = CreateFromChannel(channel, TestContext.Current.CancellationToken, TestContext.Current.CancellationToken);

            Assert.False(consumator.TryRead(out _));
            Assert.True(consumator.IsCompleted);
            Assert.False(await consumator.WaitToReadAsync());
        }

        [Fact]
        public void TryRead_WhileStreamOpenAndEmpty_ReturnsFalse()
        {
            var (_, consumator) = Create(TestContext.Current.CancellationToken);

            Assert.False(consumator.TryRead(out _));
            Assert.False(consumator.IsCompleted);
        }
    }
}
