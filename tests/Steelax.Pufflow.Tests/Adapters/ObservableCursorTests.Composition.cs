using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Tests.Adapters;

public static partial class ObservableCursorTests
{
    public sealed class Composition
    {
        private const int TimeoutMs = 5_000;

        [Fact(Timeout = TimeoutMs)]
        public async Task PeeksAcksAndSignalsReadiness()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = channel.GetWriter();
            var cursor = new ObservableCursor<int>(channel.GetReader());

            Assert.True(writer.TryWrite(1));
            Assert.True(cursor.TryPeek(out var first));
            Assert.Equal(1, first);
            cursor.Ack();

            var ready = Signal();
            using var token = cursor.OnReady(() => ready.TrySetResult());

            // The readiness is demand-driven: a failed peek declares the miss that arms the next wake.
            Assert.False(cursor.TryPeek(out _));
            Assert.True(writer.TryWrite(2));
            await ready.Task.WaitAsync(TestContext.Current.CancellationToken);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task OnReady_FiresOnCompletion_AfterMiss()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = channel.GetWriter();
            var cursor = new ObservableCursor<int>(channel.GetReader());

            var ready = Signal();
            using var token = cursor.OnReady(() => ready.TrySetResult());

            // A failed peek declares the miss; the stream ending then signals readiness.
            Assert.False(cursor.TryPeek(out _));
            writer.TryComplete();
            await ready.Task.WaitAsync(TestContext.Current.CancellationToken);

            Assert.False(cursor.TryPeek(out _));
            Assert.True(cursor.IsCompleted);
        }
    }
}