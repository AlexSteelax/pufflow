using Steelax.Pufflow.Operators.Tests.Internal;
using Steelax.Pufflow.Operators.Transforms;
using Steelax.Pufflow.Progress;
using Steelax.Pufflow.Sdk.Test;
using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Operators.Tests.Transforms;

public static partial class CarrierBypassFilterTests
{
    /// <summary>The synchronous pull surface: <c>FilterBy</c> over <c>ConsumatorCarrier</c>.</summary>
    public sealed class Consumator
    {
        private static async Task<IReadOnlyList<Carrier<int>>> RunAsync<TFilter>(
            IEnumerable<Carrier<int>> input,
            TFilter filter,
            FlowSource flow,
            CancellationToken cancellationToken)
            where TFilter : struct, IFilter<int>
        {
            flow
                .On(input).EmitConsumator()
                .FilterBy(filter)
                .Sink(out var queue);

            await flow.ExecuteAsync(cancellationToken);

            return queue.TakeAll(cancellationToken);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task KeptCarriers_PassThrough_BareProgressCoalescedIntoNext()
        {
            // The bare progress {null, 30} may fold into the next kept carrier (40) or surface as its own bare —
            // both are progress-faithful: values are intact and progress closes on the maximum.
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1, 10).Item(2, 20).Bare(30).Item(3, 40),
                new TrueFilter(), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(
                CarrierSeq<int>.Create().Item(1, 10).Item(2, 20).Item(3, 40),
                actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task BareProgress_CoalescedIntoSingleTrailingCarrier()
        {
            // Progress-only carriers carry no value to evaluate and are structural: with everything rejected,
            // the accumulated progress surfaces as bare carrier(s) closing on the stream maximum.
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Bare(50).Bare(60),
                new FalseFilter(), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(
                CarrierSeq<int>.Create().Bare(60),
                actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task RejectedWatermarkedValue_FoldedIntoNextForwardedCarrier()
        {
            // The middle value is rejected, but its watermark (100) must not be swallowed: it folds into the next
            // kept carrier or surfaces as bare progress — either way the boundary (200) is preserved.
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1, 10).Item(2, 100).Item(3, 200),
                new NotEqualsFilter(2), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(
                CarrierSeq<int>.Create().Item(1, 10).Bare(100).Item(3, 200),
                actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task RejectedCarrierWithoutWatermark_IsFullyDropped()
        {
            // Dropping a carrier that carries no watermark must not fabricate any (empty) progress.
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1).Item(2),
                new EqualsFilter(1), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(
                CarrierSeq<int>.Create().Item(1),
                actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task AllDropped_WithoutAnyWatermark_YieldsNothing()
        {
            // Everything rejected and no watermark accumulated — there is nothing to emit, not even a bare marker.
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1).Item(2),
                new FalseFilter(), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(
                CarrierSeq<int>.Create(),
                actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task DroppedHighestWatermark_DoesNotFreezeProgress()
        {
            // The only rejected value carries the stream maximum: it must surface (folded or as a trailing bare),
            // so the stream closes on 100.
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1, 10).Item(2, 100),
                new EqualsFilter(1), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(
                CarrierSeq<int>.Create().Item(1, 10).Bare(100),
                actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task PassThrough_KeepsAllWithWatermarks()
        {
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1, 10).Item(2, 20).Item(3, 30),
                new TrueFilter(), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(
                CarrierSeq<int>.Create().Item(1, 10).Item(2, 20).Item(3, 30),
                actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task MixedDrops_WatermarkSequence_StaysNonDecreasing()
        {
            // A monotonic input sliced by arbitrary drops: kept values must arrive in order and progress must
            // close on the input maximum (a trailing rejected watermark surfaces as final bare progress).
            const int n = 50;

            await using var flow = new FlowSource();
            var actual = await RunAsync(
                Enumerable.Range(0, n).Select(i => new Carrier<int>(i, Watermark.From((i + 1) * 10 / 3))),
                new ModuloNotEqualFilter(3, 1), flow, TestContext.Current.CancellationToken);

            var expected = CarrierSeq<int>.Create();
            for (var i = 0; i < n; i++)
            {
                if (i % 3 != 1)
                    expected.Item(i, (i + 1) * 10 / 3);
                else
                    expected.Bare((i + 1) * 10 / 3);
            }

            Assert.CarrierEqual(expected, actual);
        }
    }
}
