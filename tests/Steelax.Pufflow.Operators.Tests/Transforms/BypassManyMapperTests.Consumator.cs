using Steelax.Pufflow.Operators.Transforms;
using Steelax.Pufflow.Sdk.Test;

namespace Steelax.Pufflow.Operators.Tests.Transforms;

public static partial class BypassManyMapperTests
{
    /// <summary>The synchronous pull surface: <c>Expand</c> over a sync consumator.</summary>
    public sealed class Consumator
    {
        private static async Task<IReadOnlyList<int>> RunAsync<TMapper>(
            IEnumerable<int> input,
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
        public async Task ExpandsEachValueIntoMany_InOrder()
        {
            // The consumator drains the mapper's iteration before loading the next input: with a well-behaved
            // mapper each value expands fully, in order.
            await using var flow = new FlowSource();
            var results = await RunAsync([1, 2, 3], new DoubleMapper(), flow, TestContext.Current.CancellationToken);

            Assert.Equal([1, 10, 2, 20, 3, 30], results);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task EmptySource_YieldsNothing()
        {
            await using var flow = new FlowSource();
            var results = await RunAsync([], new DoubleMapper(), flow, TestContext.Current.CancellationToken);

            Assert.Empty(results);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task EmptyExpansion_YieldsNothing()
        {
            await using var flow = new FlowSource();
            var results = await RunAsync([1, 2, 3], new NothingMapper(), flow, TestContext.Current.CancellationToken);

            Assert.Empty(results);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task SingleValue_ExpandsMany_AfterReaderCompletes()
        {
            // The reader completes after loading the single input, but the mapper still emits 99 more items:
            // the mid-expansion guard keeps the stream open until the whole batch is drained.
            await using var flow = new FlowSource();
            var results = await RunAsync([1], new HundredMapper(), flow, TestContext.Current.CancellationToken);

            Assert.Equal(100, results.Count);
            Assert.Equal(Enumerable.Range(100, 100), results);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task ThrowingMapper_SurfacesFault_AfterDrainedValues()
        {
            // The mapper throws on its fourth step: the three drained values are delivered, then the fault
            // surfaces through ExecuteAsync (the pull sink faults on the read).
            await using var flow = new FlowSource();
            flow
                .On([1]).EmitConsumator()
                .Map().To<int>().UseMany(new ThrowingMapper())
                .Sink(out var queue);

            var thrown = await Assert.ThrowsAsync<AggregateException>(
                () => flow.ExecuteAsync(TestContext.Current.CancellationToken));
            Assert.Contains(thrown.InnerExceptions, static e => e is InvalidOperationException { Message: "mapper boom" });

            Assert.Equal([0, 1, 2], queue.TakeAll(TestContext.Current.CancellationToken));
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task ChainedExpands_Compose()
        {
            // Two Expand stages compose: [1] → Double → [1, 10], each expanded again → [1, 10, 10, 100].
            await using var flow = new FlowSource();
            flow
                .On([1]).EmitConsumator()
                .Map().To<int>().UseMany(new DoubleMapper())
                .Map().To<int>().UseMany(new DoubleMapper())
                .Sink(out var queue);

            await flow.ExecuteAsync(TestContext.Current.CancellationToken);

            Assert.Equal([1, 10, 10, 100], queue.TakeAll(TestContext.Current.CancellationToken));
        }
    }
}
