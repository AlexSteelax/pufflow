using Steelax.Pufflow.Operators.Transforms;
using Steelax.Pufflow.Sdk.Test;

namespace Steelax.Pufflow.Operators.Tests.Transforms;

public static partial class BypassMapperTests
{
    /// <summary>The synchronous pull surface: <c>Map</c> over a sync consumator.</summary>
    public sealed class Consumator
    {
        private static async Task<IReadOnlyList<int>> RunAsync<TMapper>(
            IEnumerable<int> input,
            TMapper mapper,
            FlowSource flow,
            CancellationToken cancellationToken)
            where TMapper : struct, IMapper<int, int>
        {
            flow
                .On(input).EmitConsumator()
                .Map().To<int>().Use(mapper)
                .Sink(out var queue);

            await flow.ExecuteAsync(cancellationToken);

            return queue.TakeAll(cancellationToken);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task ProjectsEachElementInOrder()
        {
            await using var flow = new FlowSource();
            var results = await RunAsync([1, 2, 3, 4, 5], new TimesTenMapper(), flow, TestContext.Current.CancellationToken);

            Assert.Equal([10, 20, 30, 40, 50], results);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task EmptySource_YieldsNothing()
        {
            await using var flow = new FlowSource();
            var results = await RunAsync([], new IdentityMapper(), flow, TestContext.Current.CancellationToken);

            Assert.Empty(results);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task LargeSource_AllItemsProjectedWithoutLoss()
        {
            // A large source exercises the hold-slot: when the downstream consumer is slower, the projected
            // value is retained and flushed first, so nothing is lost and order is kept.
            await using var flow = new FlowSource();
            var results = await RunAsync(Enumerable.Range(0, 100), new IncrementMapper(), flow, TestContext.Current.CancellationToken);

            Assert.Equal(Enumerable.Range(1, 100), results);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task ChainedSources_ProjectionComposes()
        {
            // Two Map stages compose: first * 10, then + 1 → 10x+1 for each element.
            await using var flow = new FlowSource();
            flow
                .On([1, 2, 3]).EmitConsumator()
                .Map().To<int>().Use(new TimesTenMapper())
                .Map().To<int>().Use(new IncrementMapper())
                .Sink(out var queue);

            await flow.ExecuteAsync(TestContext.Current.CancellationToken);

            Assert.Equal([11, 21, 31], queue.TakeAll(TestContext.Current.CancellationToken));
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task IsCompleted_AfterDrain()
        {
            await using var flow = new FlowSource();
            flow
                .On([1, 2, 3]).EmitConsumator()
                .Map().To<int>().Use(new TimesTenMapper())
                .Sink(out var queue);

            await flow.ExecuteAsync(TestContext.Current.CancellationToken);
            var results = queue.TakeAll(TestContext.Current.CancellationToken);

            Assert.Equal([10, 20, 30], results);
            Assert.True(queue.IsCompleted);
        }
    }
}
