using Steelax.Pufflow.Operators.Transforms;
using Steelax.Pufflow.Progress;
using Steelax.Pufflow.Sdk.Test;
using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Operators.Tests.Transforms;

public static partial class CarrierBypassManyMapperTests
{
    /// <summary>The synchronous pull surface: <c>Expand</c> over <c>ConsumatorCarrier</c>.</summary>
    public sealed class Consumator
    {
        private static async Task<IReadOnlyList<Carrier<int>>> RunAsync<TMapper>(
            IEnumerable<Carrier<int>> input,
            TMapper mapper,
            FlowSource flow,
            CancellationToken cancellationToken)
            where TMapper : struct, IManyMapper<int, int>
        {
            flow
                .On(input).EmitConsumator()
                .Map().To<int>().UseMany(mapper)
                .Sink(out var queue);

            await flow.ExecuteAsync(cancellationToken);

            return queue.TakeAll(cancellationToken);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task ExpandsValue_WatermarkOnFirstOutput()
        {
            // The input watermark attaches to the first output of the expansion; the rest carry none.
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1, 10),
                new BypassManyMapperTests.DoubleMapper(), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(CarrierSeq<int>.Create().Item(1, 10).Item(10), actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task BareWatermark_PassesThrough()
        {
            // A bare-watermark heartbeat carries no value to expand and passes through as bare progress.
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Bare(30),
                new BypassManyMapperTests.DoubleMapper(), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(CarrierSeq<int>.Create().Bare(30), actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task HeartbeatBetweenValues_FlowsThrough()
        {
            // The bare heartbeat (30) flows between the two expansions — progress is immediate, not deferred.
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1, 10).Bare(30).Item(2, 40),
                new BypassManyMapperTests.DoubleMapper(), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(
                CarrierSeq<int>.Create().Item(1, 10).Item(10).Bare(30).Item(2, 40).Item(20),
                actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task EmptyIteration_DoesNotLoseWatermark()
        {
            // A value that expands into nothing still surfaces its watermark as a bare progress carrier.
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1, 10),
                new BypassManyMapperTests.NothingMapper(), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(CarrierSeq<int>.Create().Bare(10), actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task EmptyIteration_MultipleValues_CoalescesToMaxBare()
        {
            // Several empty expansions accumulate into a single trailing bare carrying the stream maximum.
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1, 10).Item(2, 20).Item(3, 30),
                new BypassManyMapperTests.NothingMapper(), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(CarrierSeq<int>.Create().Bare(30), actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task EmptyIteration_WithoutWatermark_DropsInput()
        {
            // A value that expands into nothing and carries no watermark has nothing to contribute.
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1).Item(2),
                new BypassManyMapperTests.NothingMapper(), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(CarrierSeq<int>.Create(), actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task BareWithoutWatermark_IsDropped()
        {
            // A bare progress marker without a watermark carries nothing and disappears.
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1, 10).Item(new Carrier<int>(Watermark.Nothing)).Item(2, 100),
                new BypassManyMapperTests.DoubleMapper(), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(
                CarrierSeq<int>.Create().Item(1, 10).Item(10).Item(2, 100).Item(20),
                actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task NoWatermarkInput_YieldsNothingWatermarked()
        {
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1).Item(2),
                new BypassManyMapperTests.DoubleMapper(), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(
                CarrierSeq<int>.Create().Item(1).Item(10).Item(2).Item(20),
                actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task LargeExpansion_FirstCarriesWatermark()
        {
            // One input expands into a hundred outputs: only the first carries the watermark, the rest none.
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1, 42),
                new BypassManyMapperTests.HundredMapper(), flow, TestContext.Current.CancellationToken);

            var expected = CarrierSeq<int>.Create().Item(100, 42);
            for (var i = 101; i < 200; i++)
                expected.Item(i);

            Assert.CarrierEqual(expected, actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task EmptySource_YieldsNothing()
        {
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create(),
                new BypassManyMapperTests.DoubleMapper(), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(CarrierSeq<int>.Create(), actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task ThrowingMapper_SurfacesFault_AfterDrainedValues()
        {
            // The mapper throws on its fourth step: the drained values are delivered (first with the watermark),
            // then the fault surfaces through ExecuteAsync.
            await using var flow = new FlowSource();
            flow
                .On(CarrierSeq<int>.Create().Item(1, 10)).EmitConsumator()
                .Map().To<int>().UseMany(new BypassManyMapperTests.ResetThrowingMapper())
                .Sink(out var queue);

            var thrown = await Assert.ThrowsAsync<AggregateException>(
                () => flow.ExecuteAsync(TestContext.Current.CancellationToken));
            Assert.Contains(thrown.InnerExceptions, static e => e is InvalidOperationException { Message: "mapper boom" });

            Assert.CarrierEqual(CarrierSeq<int>.Create().Item(0, 10).Item(1).Item(2), queue.TakeAll(TestContext.Current.CancellationToken));
        }
    }
}
