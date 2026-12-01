using Steelax.Pufflow.Operators.Tests.Internal;
using Steelax.Pufflow.Operators.Transforms;
using Steelax.Pufflow.Progress;
using Steelax.Pufflow.Sdk.Test;
using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Operators.Tests.Transforms;

public static partial class CarrierBypassFilterTests
{
    /// <summary>
    ///     Smoke tests for the asynchronous pull surface: <c>AsyncConsumatorCarrier</c> is a mixin over the sync
    ///     consumator (full coverage lives in <see cref="Consumator"/>).
    /// </summary>
    public sealed class AsyncConsumator
    {
        private static async Task<IReadOnlyList<Carrier<int>>> RunAsync<TFilter>(
            IEnumerable<Carrier<int>> input,
            TFilter filter,
            FlowSource flow,
            CancellationToken cancellationToken)
            where TFilter : struct, IFilter<int>
        {
            flow
                .On(input).EmitAsyncConsumator()
                .FilterBy(filter)
                .Sink(out var queue);

            await flow.ExecuteAsync(cancellationToken);

            return queue.TakeAll(cancellationToken);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task KeptCarriers_PassThrough_BareProgressCoalescedIntoNext()
        {
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1, 10).Item(2, 20).Bare(30).Item(3, 40),
                new TrueFilter(), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(
                CarrierSeq<int>.Create().Item(1, 10).Item(2, 20).Item(3, 40),
                actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task RejectedWatermarkedValue_FoldedIntoNextForwardedCarrier()
        {
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Item(1, 10).Item(2, 100).Item(3, 200),
                new NotEqualsFilter(2), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(
                CarrierSeq<int>.Create().Item(1, 10).Bare(100).Item(3, 200),
                actual);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task BareProgress_CoalescedIntoSingleTrailingCarrier()
        {
            await using var flow = new FlowSource();
            var actual = await RunAsync(
                CarrierSeq<int>.Create().Bare(50).Bare(60),
                new FalseFilter(), flow, TestContext.Current.CancellationToken);

            Assert.CarrierEqual(
                CarrierSeq<int>.Create().Bare(60),
                actual);
        }
    }
}
