using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Tests.Adapters;

public static partial class ObservableWriterTests
{
    /// <summary>
    ///     A ready-notifying producator (<c>CanNotify=true</c>) is signalled through its own readiness:
    ///     the callback fires when capacity frees, without any rejected write arming the bridge.
    /// </summary>
    public sealed class Notified
    {
        private const int TimeoutMs = 5_000;

        [Fact(Timeout = TimeoutMs)]
        public async Task OnReady_FiresWhenCapacityFrees_AfterMiss()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = new ObservableWriter<int>(channel.GetWriter(canNotify: true));
            var reader = channel.GetReader();

            var ready = Signal();
            using var token = writer.OnReady(() => ready.TrySetResult());

            // The readiness is demand-driven: a rejected write declares the miss that arms the next wake.
            Assert.True(writer.TryWrite(1));
            Assert.False(writer.TryWrite(2));
            Assert.True(reader.TryRead(out _));
            await ready.Task.WaitAsync(TestContext.Current.CancellationToken);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task OnReady_FiresOnCompletion_AfterMiss()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = new ObservableWriter<int>(channel.GetWriter(canNotify: true));

            var ready = Signal();
            using var token = writer.OnReady(() => ready.TrySetResult());

            // A rejected write declares the miss; completing the target then signals readiness.
            Assert.True(writer.TryWrite(1));
            Assert.False(writer.TryWrite(2));
            writer.TryComplete();
            await ready.Task.WaitAsync(TestContext.Current.CancellationToken);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task DisposedToken_DoesNotFire()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = new ObservableWriter<int>(channel.GetWriter(canNotify: true));
            var reader = channel.GetReader();

            var ready = Signal();
            var token = writer.OnReady(() => ready.TrySetResult());
            token.Dispose();

            Assert.True(writer.TryWrite(1));
            Assert.True(reader.TryRead(out _));
            await Task.Delay(200, TestContext.Current.CancellationToken);

            Assert.False(ready.Task.IsCompleted);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task OnReady_FiresWhenCapacityFrees_WithoutPriorMiss()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = new ObservableWriter<int>(channel.GetWriter(canNotify: true));
            var reader = channel.GetReader();

            var ready = Signal();
            using var token = writer.OnReady(() => ready.TrySetResult());

            // A notifying producator signals readiness whenever capacity frees — no rejected write is required
            // to arm the signal (unlike the WaitToWriteAsync bridge used for non-notifying producators).
            Assert.True(writer.TryWrite(1));
            Assert.True(reader.TryRead(out _));
            await ready.Task.WaitAsync(TestContext.Current.CancellationToken);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task MultipleSubscribers_AllFireOnReadiness()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = new ObservableWriter<int>(channel.GetWriter(canNotify: true));
            var reader = channel.GetReader();

            var first = Signal();
            var second = Signal();
            using var token1 = writer.OnReady(() => first.TrySetResult());
            using var token2 = writer.OnReady(() => second.TrySetResult());

            Assert.True(writer.TryWrite(1));
            Assert.False(writer.TryWrite(2));
            Assert.True(reader.TryRead(out _));
            await first.Task.WaitAsync(TestContext.Current.CancellationToken);
            await second.Task.WaitAsync(TestContext.Current.CancellationToken);
        }
    }
}