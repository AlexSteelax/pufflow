using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Tests.Adapters;

public static partial class ObservableReaderTests
{
    /// <summary>
    ///     A ready-notifying consumator (<c>CanNotify=true</c>) is signalled through its own readiness:
    ///     the callback fires immediately when data arrives, without any read arming the bridge.
    /// </summary>
    public sealed class Notified
    {
        private const int TimeoutMs = 5_000;

        [Fact(Timeout = TimeoutMs)]
        public async Task OnReady_FiresWhenDataArrives_AfterMiss()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = channel.GetWriter();
            var reader = new ObservableReader<int>(channel.GetReader(canNotify: true));

            var ready = Signal();
            using var token = reader.OnReady(() => ready.TrySetResult());

            // The readiness is demand-driven: a failed read declares the miss that arms the next wake.
            Assert.False(reader.TryRead(out _));
            Assert.True(writer.TryWrite(42));
            await ready.Task.WaitAsync(TestContext.Current.CancellationToken);

            Assert.True(reader.TryRead(out var value));
            Assert.Equal(42, value);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task DisposedToken_DoesNotFire()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = channel.GetWriter();
            var reader = new ObservableReader<int>(channel.GetReader(canNotify: true));

            var ready = Signal();
            var token = reader.OnReady(() => ready.TrySetResult());
            token.Dispose();

            Assert.True(writer.TryWrite(42));
            await Task.Delay(200, TestContext.Current.CancellationToken);

            Assert.False(ready.Task.IsCompleted);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task OnReady_FiresOnCompletion_AfterMiss()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = channel.GetWriter();
            var reader = new ObservableReader<int>(channel.GetReader(canNotify: true));

            var ready = Signal();
            using var token = reader.OnReady(() => ready.TrySetResult());

            // A failed read declares the miss; the stream ending then signals readiness.
            Assert.False(reader.TryRead(out _));
            writer.TryComplete();
            await ready.Task.WaitAsync(TestContext.Current.CancellationToken);

            Assert.False(reader.TryRead(out _));
            Assert.True(reader.IsCompleted);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task MultipleSubscribers_AllFireOnReadiness()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = channel.GetWriter();
            var reader = new ObservableReader<int>(channel.GetReader(canNotify: true));

            var first = Signal();
            var second = Signal();
            using var token1 = reader.OnReady(() => first.TrySetResult());
            using var token2 = reader.OnReady(() => second.TrySetResult());

            Assert.False(reader.TryRead(out _));
            Assert.True(writer.TryWrite(1));
            await first.Task.WaitAsync(TestContext.Current.CancellationToken);
            await second.Task.WaitAsync(TestContext.Current.CancellationToken);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task OnReady_DoesNotFire_WithoutPriorMiss()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = channel.GetWriter();
            var reader = new ObservableReader<int>(channel.GetReader(canNotify: true));

            var ready = Signal();
            using var token = reader.OnReady(() => ready.TrySetResult());

            // No failed read has declared a miss — readiness is demand-driven and stays quiet.
            Assert.True(writer.TryWrite(42));
            await Task.Delay(200, TestContext.Current.CancellationToken);

            Assert.False(ready.Task.IsCompleted);
        }
    }
}