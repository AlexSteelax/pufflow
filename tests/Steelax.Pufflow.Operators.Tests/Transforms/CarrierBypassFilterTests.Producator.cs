using Steelax.Pufflow.Operators.Tests.Internal;
using Steelax.Pufflow.Operators.Transforms;
using Steelax.Pufflow.Progress;
using Steelax.Pufflow.Sdk.Test;
using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Operators.Tests.Transforms;

public static partial class CarrierBypassFilterTests
{
    /// <summary>The synchronous push surface: <c>FilterBy</c> over <c>ProducatorCarrier</c>.</summary>
    public sealed class Producator
    {
        private static async Task<IReadOnlyList<Carrier<int>>> RunAsync<TFilter>(
            IEnumerable<Carrier<int>> input,
            TFilter filter,
            FlowSource flow,
            CancellationToken cancellationToken)
            where TFilter : struct, IFilter<int>
        {
            flow
                .On(input).EmitProducator()
                .FilterBy(filter)
                .Sink(out var queue);

            await flow.ExecuteAsync(cancellationToken);

            return queue.TakeAll(cancellationToken);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task KeptCarriers_PassThrough_WithWatermarks()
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
        public async Task BareProgressInput_IsForwarded()
        {
            // Bare progress carries no value to evaluate and is forwarded as-is — progress never regresses.
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Bare(10).Item(1, 20).Bare(30),
                new TrueFilter(), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(
                CarrierSeq<int>.Create().Bare(10).Item(1, 20).Bare(30),
                actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task AllRejected_WithWatermarks_ClosesOnMax()
        {
            // The push endpoint cannot look ahead: each rejected watermarked value re-emits its progress as a bare
            // in place — the stream closes on the input maximum.
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1, 10).Item(2, 20).Item(3, 30),
                new FalseFilter(), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(
                CarrierSeq<int>.Create().Bare(10).Bare(20).Bare(30),
                actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task AllRejected_WithoutWatermark_YieldsNothing()
        {
            // Everything rejected and nothing carries a watermark — there is nothing to emit.
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1).Item(2),
                new FalseFilter(), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(
                CarrierSeq<int>.Create(),
                actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task DroppedHighestWatermark_SurfacesAsBareProgress()
        {
            // The only rejected value carries the stream maximum: it re-emits as a bare, so progress closes on 100.
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1, 10).Item(2, 100),
                new EqualsFilter(1), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(
                CarrierSeq<int>.Create().Item(1, 10).Bare(100),
                actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task LargeSource_NoLossUnderBackpressure()
        {
            // A large push stream forces the spool to park: nothing is lost and progress closes on the maximum.
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                Enumerable.Range(1, 100).Select(i => new Carrier<int>(i, Watermark.From(i * 10))),
                new TrueFilter(), flow, TestContext.Current.CancellationToken);

            var expected = CarrierSeq<int>.Create();
            for (var i = 1; i <= 100; i++)
                expected.Item(i, i * 10);

            Assert.CarrierEqual(expected, actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task RejectedWatermarkedValue_ReEmitsBareProgress_CarryingItsWatermark()
        {
            // The push endpoint forwards each rejected watermarked value as bare progress (it cannot look ahead
            // into the next carrier) — the boundary (100) must not be swallowed, and progress closes on 200.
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
    }
}
