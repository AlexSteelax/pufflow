using Steelax.Pufflow.Operators.Transforms;
using Steelax.Pufflow.Operators.Tests.Internal;
using Steelax.Pufflow.Sdk.Test;

namespace Steelax.Pufflow.Operators.Tests.Transforms;

public static partial class BypassFilterTests
{
    /// <summary>The synchronous pull surface: <c>Filter</c> over a sync consumator.</summary>
    public sealed class Consumator
    {
        private static async Task<IReadOnlyList<int>> RunAsync<TFilter>(
            IEnumerable<int> input,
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
        public async Task KeepsMatchingValues_InOrder()
        {
            await using var flow = new FlowSource();
            var results = await RunAsync([1, 2, 3, 4, 5, 6], new EvenFilter(), flow, TestContext.Current.CancellationToken);

            Assert.Equal([2, 4, 6], results);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task DropsNonMatchingValues()
        {
            await using var flow = new FlowSource();
            var results = await RunAsync([1, 2, 3, 4], new NotEqualsFilter(2), flow, TestContext.Current.CancellationToken);

            Assert.Equal([1, 3, 4], results);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task AllDropped_CompletesWithNothing()
        {
            await using var flow = new FlowSource();
            var results = await RunAsync([1, 2, 3], new FalseFilter(), flow, TestContext.Current.CancellationToken);

            Assert.Empty(results);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task PassThrough_KeepsAll()
        {
            await using var flow = new FlowSource();
            var results = await RunAsync([1, 2, 3], new TrueFilter(), flow, TestContext.Current.CancellationToken);

            Assert.Equal([1, 2, 3], results);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task EmptySource_YieldsNothing()
        {
            await using var flow = new FlowSource();
            var results = await RunAsync([], new TrueFilter(), flow, TestContext.Current.CancellationToken);

            Assert.Empty(results);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task LargeSource_NoLossUnderBackpressure()
        {
            await using var flow = new FlowSource();
            var results = await RunAsync(Enumerable.Range(1, 100), new EvenFilter(), flow, TestContext.Current.CancellationToken);

            Assert.Equal(Enumerable.Range(1, 50).Select(static v => v * 2), results);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task IsCompleted_AfterDrain()
        {
            await using var flow = new FlowSource();
            flow
                .On([1, 2, 3]).EmitConsumator()
                .FilterBy(new EvenFilter())
                .Sink(out var queue);

            await flow.ExecuteAsync(TestContext.Current.CancellationToken);
            var results = queue.TakeAll(TestContext.Current.CancellationToken);

            Assert.Equal([2], results);
            Assert.True(queue.IsCompleted);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task ChainedFilters_Compose()
        {
            // Two Filter stages compose: evens first, then the >= 4 predicate → [4, 6].
            await using var flow = new FlowSource();
            flow
                .On([1, 2, 3, 4, 5, 6]).EmitConsumator()
                .FilterBy(new EvenFilter())
                .FilterBy(new GreaterThanOrEqualFilter(4))
                .Sink(out var queue);

            await flow.ExecuteAsync(TestContext.Current.CancellationToken);

            Assert.Equal([4, 6], queue.TakeAll(TestContext.Current.CancellationToken));
        }
    }
}
