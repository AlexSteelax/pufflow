using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Tests.Adapters;

public static partial class ObservableReaderTests
{
    /// <summary>
    ///     A consumator with <c>CanNotify=false</c> is bridged through the internal <c>WaitToReadAsync</c>
    ///     signal: data alone does not raise readiness — the bridge is armed only by a failed read.
    /// </summary>
    public sealed class Bridge
    {
        private const int TimeoutMs = 5_000;

        [Fact(Timeout = TimeoutMs)]
        public async Task OnReady_DoesNotFireUntilBridgeArmed()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = channel.GetWriter();
            var reader = new ObservableReader<int>(channel.GetReader(canNotify: false));

            var fired = 0;
            var ready = Signal();
            using var token = reader.OnReady(() =>
            {
                Interlocked.Increment(ref fired);
                ready.TrySetResult();
            });

            // Data alone does not signal: the bridge is armed only by a failed read.
            Assert.True(writer.TryWrite(1));
            Assert.True(reader.TryRead(out var first));
            Assert.Equal(1, first);
            Assert.False(ready.Task.IsCompleted);

            // A failed read arms the bridge; the next write fires readiness.
            Assert.False(reader.TryRead(out _));
            Assert.True(writer.TryWrite(2));
            await ready.Task.WaitAsync(TestContext.Current.CancellationToken);

            Assert.Equal(1, fired);
            Assert.True(reader.TryRead(out var second));
            Assert.Equal(2, second);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task OnReady_FiresOnCompletion_AfterBridgeArmed()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = channel.GetWriter();
            var reader = new ObservableReader<int>(channel.GetReader(canNotify: false));

            var ready = Signal();
            using var token = reader.OnReady(() => ready.TrySetResult());

            // The bridge is armed by a failed read; the stream ending then signals readiness.
            Assert.False(reader.TryRead(out _));
            writer.TryComplete();
            await ready.Task.WaitAsync(TestContext.Current.CancellationToken);

            Assert.False(reader.TryRead(out _));
            Assert.True(reader.IsCompleted);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task DisposedToken_DoesNotFire()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = channel.GetWriter();
            var reader = new ObservableReader<int>(channel.GetReader(canNotify: false));

            var ready = Signal();
            var token = reader.OnReady(() => ready.TrySetResult());
            token.Dispose();

            Assert.False(reader.TryRead(out _));   // arm the bridge
            Assert.True(writer.TryWrite(42));
            await Task.Delay(200, TestContext.Current.CancellationToken);

            Assert.False(ready.Task.IsCompleted);
        }
    }
}