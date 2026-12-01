using Steelax.Pufflow.Operators.Transforms;
using Steelax.Pufflow.Progress;
using Steelax.Pufflow.Sdk.Test;
using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Operators.Tests.Transforms;

public static partial class CarrierBypassManyMapperTests
{
    /// <summary>
    ///     Smoke tests for the asynchronous push surface: <c>AsyncProducatorCarrier</c> is a mixin over the sync
    ///     producator (full coverage lives in <see cref="Producator"/>).
    /// </summary>
    public sealed class AsyncProducator
    {
        private static async Task<IReadOnlyList<Carrier<int>>> RunAsync<TMapper>(
            IEnumerable<Carrier<int>> input,
            TMapper mapper,
            FlowSource flow,
            CancellationToken cancellationToken)
            where TMapper : struct, IManyMapper<int, int>
        {
            flow
                .On(input).EmitAsyncProducator()
                .Map().To<int>().UseMany(mapper)
                .Sink(out var queue);

            await flow.ExecuteAsync(cancellationToken);

            return queue.TakeAll(cancellationToken);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task ExpandsValue_WatermarkOnFirstOutput()
        {
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1, 10),
                new BypassManyMapperTests.DoubleMapper(), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(CarrierSeq<int>.Create().Item(1, 10).Item(10), actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task BareWatermark_PassesThrough()
        {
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
    }
}
