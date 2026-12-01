using Steelax.Pufflow.Operators.Transforms;
using Steelax.Pufflow.Operators.Tests.Internal;
using Steelax.Pufflow.Sdk.Test;

namespace Steelax.Pufflow.Operators.Tests.Transforms;

public static partial class BypassFilterTests
{
    /// <summary>
    ///     Smoke tests for the asynchronous push surface: the <see cref="BypassFilter{TValue, TFilter}.AsyncProducator"/>
    ///     is a mixin over the sync producator (full coverage lives in <see cref="Producator"/>).
    /// </summary>
    public sealed class AsyncProducator
    {
        private static async Task<IReadOnlyList<int>> RunAsync<TFilter>(
            IEnumerable<int> input,
            TFilter filter,
            FlowSource flow,
            CancellationToken cancellationToken)
            where TFilter : struct, IFilter<int>
        {
            flow
                .On(input).EmitAsyncProducator()
                .FilterBy(filter)
                .Sink(out var queue);

            await flow.ExecuteAsync(cancellationToken);

            return queue.TakeAll(cancellationToken);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task KeepsMatchingValues_InOrder()
        {
            await using var flow = new FlowSource();
            var results = await RunAsync([1, 2, 3, 4, 5, 6], new EvenFilter(), flow, TestContext.Current.CancellationToken);

            Assert.Equal([2, 4, 6], results);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task AllDropped_CompletesWithNothing()
        {
            await using var flow = new FlowSource();
            var results = await RunAsync([1, 2, 3], new FalseFilter(), flow, TestContext.Current.CancellationToken);

            Assert.Empty(results);
        }
    }
}
