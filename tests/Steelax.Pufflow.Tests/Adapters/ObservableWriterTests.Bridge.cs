using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Tests.Adapters;

public static partial class ObservableWriterTests
{
    /// <summary>
    ///     A producator with <c>CanNotify=false</c> is bridged through the internal <c>WaitToWriteAsync</c>
    ///     signal: filling the target does not raise readiness — the bridge is armed only by a rejected write.
    /// </summary>
    public sealed class Bridge
    {
        private const int TimeoutMs = 5_000;

        [Fact(Timeout = TimeoutMs)]
        public async Task OnReady_FiresWhenCapacityFrees_AfterBridgeArmed()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = new ObservableWriter<int>(channel.GetWriter(canNotify: false));
            var reader = channel.GetReader();

            var fired = 0;
            var ready = Signal();
            using var token = writer.OnReady(() =>
            {
                Interlocked.Increment(ref fired);
                ready.TrySetResult();
            });

            // Filling the target does not signal: the bridge is armed only by a rejected write.
            Assert.True(writer.TryWrite(1));
            Assert.False(ready.Task.IsCompleted);

            // A rejected write arms the bridge; freeing capacity fires readiness.
            Assert.False(writer.TryWrite(2));
            Assert.True(reader.TryRead(out _));
            await ready.Task.WaitAsync(TestContext.Current.CancellationToken);

            Assert.Equal(1, fired);
            Assert.True(writer.TryWrite(2));
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task OnReady_FiresOnCompletion_AfterBridgeArmed()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = new ObservableWriter<int>(channel.GetWriter(canNotify: false));

            var ready = Signal();
            using var token = writer.OnReady(() => ready.TrySetResult());

            // A rejected write arms the bridge; completing the target then signals readiness.
            Assert.True(writer.TryWrite(1));
            Assert.False(writer.TryWrite(2));
            writer.TryComplete();
            await ready.Task.WaitAsync(TestContext.Current.CancellationToken);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task DisposedToken_DoesNotFire()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = new ObservableWriter<int>(channel.GetWriter(canNotify: false));
            var reader = channel.GetReader();

            var ready = Signal();
            var token = writer.OnReady(() => ready.TrySetResult());
            token.Dispose();

            Assert.True(writer.TryWrite(1));
            Assert.False(writer.TryWrite(2));   // arm the bridge
            Assert.True(reader.TryRead(out _));
            await Task.Delay(200, TestContext.Current.CancellationToken);

            Assert.False(ready.Task.IsCompleted);
        }
    }
}