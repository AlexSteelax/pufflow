using System.Threading.Channels;

namespace Steelax.Pufflow.Tests;

// ReSharper disable AccessToDisposedClosure

public static partial class AsyncConsumatorByEnumeratorTests
{
    /// <summary>
    ///     The cancellation path: a canceled token completes the stream, and a canceled enumerator move is
    ///     treated as completion rather than a data error.
    /// </summary>
    public sealed class Cancellation
    {
        [FlakyFact(Timeout = TimeoutMs)]
        public async Task Cancellation_CompletesStream()
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
            var (channel, consumator) = Create(cts.Token);

            var task = Task.Run(() => ConsumeAllAsync(consumator), TestContext.Current.CancellationToken);

            Assert.False(task.IsCompleted);

            await cts.CancelAsync();

            var (spins, waiters, result) = await task.WaitAsync(TestContext.Current.CancellationToken);

            Assert.Empty(result);
            Assert.Equal(1, spins);
            Assert.Equal(1, waiters);

            channel.TryComplete();

            await consumator.DisposeAsync();
        }

        [FlakyFact(Timeout = TimeoutMs)]
        public async Task CanceledEnumeratorMove_CompletesStream_AndWaitToReadReturnsFalse()
        {
            using var cts = new CancellationTokenSource();
            var channel = Channel.CreateUnbounded<int>();
            var consumator = CreateFromChannel(channel, cts.Token, TestContext.Current.CancellationToken);

            var task = Task.Run(() => ConsumeAllAsync(consumator));

            await cts.CancelAsync();

            var (_, _, result) = await task.WaitAsync(TestContext.Current.CancellationToken);

            Assert.Empty(result);
            Assert.True(consumator.IsCompleted);
            Assert.False(await consumator.WaitToReadAsync());

            channel.Writer.TryComplete();
            await consumator.DisposeAsync();
        }
    }
}
