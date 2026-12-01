using Steelax.Pufflow.Sdk.Test.Common;
using Steelax.Toolkit.HighPerformance.Primitives;

namespace Steelax.Pufflow.Tests.Adapters;

public static partial class ObservableSpoolerTests
{
    public sealed class Composition
    {
        private const int TimeoutMs = 5_000;

        [Fact(Timeout = TimeoutMs)]
        public async Task WritesAndSignalsReadiness()
        {
            var channel = new NotifiedChannel<int>(1);
            var spool = new ObservableSpooler<int, SingleSlot<int>>(channel.GetWriter(), new SingleSlot<int>());
            var reader = channel.GetReader();

            Assert.True(spool.TryWrite(1));
            Assert.True(spool.TryWrite(2));

            var ready = Signal();
            using var token = spool.OnReady(() => ready.TrySetResult());

            // Backpressure: the rejected flush write arms the demand-driven readiness.
            Assert.False(spool.TryWrite(3));
            Assert.True(reader.TryRead(out var value));
            Assert.Equal(1, value);
            await ready.Task.WaitAsync(TestContext.Current.CancellationToken);
        }

        [Fact]
        public void TryComplete_FlushesParkedAndCompletes()
        {
            var channel = new NotifiedChannel<int>(1);
            var spool = new ObservableSpooler<int, SingleSlot<int>>(channel.GetWriter(), new SingleSlot<int>());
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

        [Fact]
        public void FlushAndHasCapacity_AreForwarded()
        {
            var channel = new NotifiedChannel<int>(1);
            var spool = new ObservableSpooler<int, SingleSlot<int>>(channel.GetWriter(), new SingleSlot<int>());
            var reader = channel.GetReader();

            Assert.True(spool.HasCapacity);

            Assert.True(spool.TryWrite(1));   // delivered into the channel
            Assert.True(spool.TryWrite(2));   // parked — buffer full
            Assert.False(spool.HasCapacity);

            Assert.True(reader.TryRead(out var first));
            Assert.Equal(1, first);

            spool.Flush();                     // drains the parked value
            Assert.True(reader.TryRead(out var second));
            Assert.Equal(2, second);
            Assert.True(spool.HasCapacity);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task OnReady_FiresOnCompletion_AfterMiss()
        {
            var channel = new NotifiedChannel<int>(1);
            var spool = new ObservableSpooler<int, SingleSlot<int>>(channel.GetWriter(), new SingleSlot<int>());

            var ready = Signal();
            using var token = spool.OnReady(() => ready.TrySetResult());

            Assert.True(spool.TryWrite(1));
            Assert.True(spool.TryWrite(2));    // parked
            Assert.False(spool.TryWrite(3));   // backpressure arms the writer's readiness
            channel.GetWriter().TryComplete(); // completing the target ends the stream
            await ready.Task.WaitAsync(TestContext.Current.CancellationToken);
        }
    }
}