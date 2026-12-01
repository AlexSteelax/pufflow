using Steelax.Pufflow.Operators.Transforms;
using Steelax.Pufflow.Progress;
using Steelax.Pufflow.Sdk.Test;
using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Operators.Tests.Transforms;

public static partial class CarrierBypassManyMapperTests
{
    /// <summary>The synchronous push surface: <c>Expand</c> over <c>ProducatorCarrier</c>.</summary>
    public sealed class Producator
    {
        private static async Task<IReadOnlyList<Carrier<int>>> RunAsync<TMapper>(
            IEnumerable<Carrier<int>> input,
            TMapper mapper,
            FlowSource flow,
            CancellationToken cancellationToken)
            where TMapper : struct, IManyMapper<int, int>
        {
            flow
                .On(input).EmitProducator()
                .Map().To<int>().UseMany(mapper)
                .Sink(out var queue);

            await flow.ExecuteAsync(cancellationToken);

            return queue.TakeAll(cancellationToken);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task ExpandsValue_WatermarkOnFirstOutput()
        {
            // The push endpoint attaches the input watermark to the first output of the expansion only.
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
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1, 10).Bare(30).Item(2, 40),
                new BypassManyMapperTests.DoubleMapper(), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(
                CarrierSeq<int>.Create().Item(1, 10).Item(10).Bare(30).Item(2, 40).Item(20),
                actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task EmptyIteration_EmitsBareWithWatermark()
        {
            // A value that expands into nothing still surfaces its watermark as a bare progress carrier.
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1, 10),
                new BypassManyMapperTests.NothingMapper(), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(CarrierSeq<int>.Create().Bare(10), actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task EmptyIteration_MultipleValues_EmitsBarePerItem()
        {
            // The push endpoint cannot look ahead: each empty watermarked expansion re-emits its progress as a
            // separate bare carrier.
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1, 10).Item(2, 20),
                new BypassManyMapperTests.NothingMapper(), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(CarrierSeq<int>.Create().Bare(10).Bare(20), actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task LargeSource_NoLossUnderBackpressure()
        {
            // A large push stream forces the spool to park: nothing is lost, values stay in order, and progress
            // closes on the input maximum.
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                Enumerable.Range(0, 100).Select(i => new Carrier<int>(i, Watermark.From(i + 1))),
                new BypassManyMapperTests.DoubleMapper(), flow, TestContext.Current.CancellationToken);

            var expected = CarrierSeq<int>.Create();
            for (var i = 0; i < 100; i++)
            {
                expected.Item(i, i + 1);
                expected.Item(i * 10);
            }

            Assert.CarrierEqual(expected, actual);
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
            // The mapper throws on its fourth step: the drained values (a timing-dependent prefix — the fault
            // path may abandon the parked tail) are delivered, then the fault surfaces through ExecuteAsync.
            await using var flow = new FlowSource();
            flow
                .On(CarrierSeq<int>.Create().Item(1, 10)).EmitProducator()
                .Map().To<int>().UseMany(new BypassManyMapperTests.ResetThrowingMapper())
                .Sink(out var queue);

            var thrown = await Assert.ThrowsAsync<AggregateException>(
                () => flow.ExecuteAsync(TestContext.Current.CancellationToken));
            Assert.Contains(thrown.InnerExceptions, static e => e is InvalidOperationException { Message: "mapper boom" });

            var values = queue.TakeAll(TestContext.Current.CancellationToken).Where(static c => c.HasValue).Select(static c => c.Value).ToArray();
            Assert.Equal(Enumerable.Range(0, 3).Take(values.Length), values);
        }
    }
}
