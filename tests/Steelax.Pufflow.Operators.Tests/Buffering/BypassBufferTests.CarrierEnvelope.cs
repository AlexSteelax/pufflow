using Steelax.Pufflow.Progress;
using Steelax.Pufflow.Sdk.Test;
using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Operators.Tests.Buffering;

public static partial class BypassBufferTests
{
    /// <summary>
    ///     Carrier-envelope integrity through <c>Buffering(capacity)</c>: the buffer is a passive relay, so a
    ///     <see cref="Carrier{T}" /> must arrive downstream identical — value, attached watermark, and
    ///     <c>HasValue</c> flag. In particular the two similar watermark states must not be confused:
    ///     <c>Watermark.Nothing()</c> (logical <c>-1</c>) and <c>Watermark.From(0)</c> — a real tick that stays
    ///     distinct from <c>default(Watermark)</c>, which equals the <c>Nothing</c> sentinel.
    /// </summary>
    public sealed class CarrierEnvelope
    {
        private const int TimeoutMs = 2_000;

        private static async Task<List<Carrier<int>>> RunAsync(
            IEnumerable<Carrier<int>> input,
            int capacity,
            FlowSource flow,
            CancellationToken cancellationToken)
        {
            flow
                .On(input).EmitAsyncProducator()
                .Buffering(capacity)
                .Sink(out var queue);

            await flow.ExecuteAsync(cancellationToken);

            return queue.TakeAll(cancellationToken).ToList();
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task WatermarksAndValues_PassThroughUnchanged()
        {
            var input = CarrierSeq<int>.Create()
                .Item(1, 10)
                .Item(2, 20)
                .Bare(30)   // bare progress
                .Item(3, 25)
                .Bare(40);

            await using var flow = new FlowSource();
            var actual = await RunAsync(input, capacity: 3, flow, TestContext.Current.CancellationToken);

            Assert.Equal(input, actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task NothingWatermark_StaysNothing_NotZero()
        {
            // Watermark.Nothing() is the logical -1 sentinel (and default(Watermark) equals it). The buffer must
            // relay it as-is; a corrupted read (default slot, ignored TryRead bool) would surface as Nothing
            // instead of a distinct real tick.
            var input = CarrierSeq<int>.Create()
                .Item(new Carrier<int>(Watermark.Nothing))
                .Item(new Carrier<int>(Watermark.Nothing));

            await using var flow = new FlowSource();
            var actual = await RunAsync(input, capacity: 2, flow, TestContext.Current.CancellationToken);

            Assert.Equal(2, actual.Count);
            Assert.All(actual, static i => Assert.Equal(-1L, (long)i.Watermark));
            Assert.All(actual, static i => Assert.False(i.HasValue));

            Assert.DoesNotContain(actual, static i => (long)i.Watermark == 0);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task ZeroInputWatermark_StaysZero_NotTurnedIntoNothing()
        {
            // Watermark.From(0) is a legitimate real tick — as a lead-in to the biased representation it stays
            // distinct from both the -1 Nothing sentinel and default(Watermark).
            var input = CarrierSeq<int>.Create()
                .Item(5, 0)
                .Bare(0);

            await using var flow = new FlowSource();
            var actual = await RunAsync(input, capacity: 2, flow, TestContext.Current.CancellationToken);

            Assert.Equal(2, actual.Count);
            Assert.Equal(input, actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task RingWrapAround_NoPhantomDefaultSlots()
        {
            // More items than the ring capacity (capacity 1 → 2 slots) force the reader to wrap around its
            // sequence. Every read must return exactly one written item; a failed read must not leak a
            // default(Carrier) whose watermark would read as Nothing.
            var input = CarrierSeq<int>.Create()
                .Item(1, 10)
                .Item(new Carrier<int>(Watermark.Nothing))
                .Item(2, 20)
                .Item(3, 30)
                .Bare(0)
                .Item(4, 40);

            await using var flow = new FlowSource();
            var actual = await RunAsync(input, capacity: 1, flow, TestContext.Current.CancellationToken);

            Assert.Equal(input, actual);
            Assert.Equal(6, actual.Count);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task Backpressure_ManyCarriers_AllDeliveredIntact()
        {
            // A long stream at capacity 2: the writer applies backpressure repeatedly; every carrier must still
            // arrive once, in order, with its watermark untouched.
            var input = CarrierSeq<int>.Create();
            for (var i = 0; i < 100; i++)
            {
                if (i % 3 == 0)
                    input.Item(i);
                else
                    input.Item(i, i * 10);
            }

            await using var flow = new FlowSource();
            var actual = await RunAsync(input, capacity: 2, flow, TestContext.Current.CancellationToken);

            Assert.Equal(input, actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task EmptySource_YieldsNoPhantomCarriers()
        {
            await using var flow = new FlowSource();
            var actual = await RunAsync(CarrierSeq<int>.Create(), capacity: 2, flow, TestContext.Current.CancellationToken);

            Assert.Empty(actual);
        }
    }
}
