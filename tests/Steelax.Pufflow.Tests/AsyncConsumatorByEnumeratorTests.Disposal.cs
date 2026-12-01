namespace Steelax.Pufflow.Tests;

// ReSharper disable AccessToDisposedClosure

public static partial class AsyncConsumatorByEnumeratorTests
{
    /// <summary>
    ///     The disposal path: the underlying enumerator is disposed once, and an in-flight move settles when
    ///     the source completes.
    /// </summary>
    public sealed class Disposal
    {
        [FlakyFact(Timeout = TimeoutMs)]
        public async Task DisposeAsync_DisposesUnderlyingEnumerator()
        {
            var disposeCount = 0;
            var consumator = new AsyncConsumatorByEnumerator<int>(
                new TrackingEnumerator(() => disposeCount++),
                TestContext.Current.CancellationToken);

            await consumator.DisposeAsync();

            Assert.Equal(1, disposeCount);
            Assert.True(consumator.IsCompleted);
        }

        [FlakyFact(Timeout = TimeoutMs)]
        public async Task DisposeAsync_WithInFlightRead_SettlesWhenSourceCompletes()
        {
            var (channel, consumator) = Create(TestContext.Current.CancellationToken);

            var task = Task.Run(() => ConsumeAllAsync(consumator));

            channel.TryComplete();

            await consumator.DisposeAsync();

            var (_, _, result) = await task.WaitAsync(TestContext.Current.CancellationToken);

            Assert.Empty(result);
            Assert.True(consumator.IsCompleted);
        }
    }
}
