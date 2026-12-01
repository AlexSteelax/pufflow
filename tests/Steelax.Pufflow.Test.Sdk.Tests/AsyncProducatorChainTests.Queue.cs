using Steelax.Pufflow.Sdk.Test;

namespace Steelax.Pufflow.Test.Sdk.Tests;

public static partial class AsyncProducatorChainTests
{
    public sealed class Queue
    {
        private const int TimeoutMs = 10_000;

        [Fact(Timeout = TimeoutMs)]
        public async Task DeliversInOrder_AndCompletes()
        {
            await using var flow = new FlowSource();
            var expected = Enumerable.Range(1, 100).ToArray();

            flow.On(expected).EmitAsyncProducator().Sink(out var queue);

            await flow.ExecuteAsync(TestContext.Current.CancellationToken);

            Assert.Equal(expected, queue.TakeAll( TestContext.Current.CancellationToken));
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task DeliversSingleItem()
        {
            await using var flow = new FlowSource();

            flow.On([42]).EmitAsyncProducator().Sink(out var queue);

            await flow.ExecuteAsync(TestContext.Current.CancellationToken);

            Assert.Equal([42], queue.TakeAll( TestContext.Current.CancellationToken));
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task EmptySource_CompletesWithNothing()
        {
            await using var flow = new FlowSource();

            flow.On(Array.Empty<int>()).EmitAsyncProducator().Sink(out var queue);

            await flow.ExecuteAsync(TestContext.Current.CancellationToken);

            Assert.Empty(queue.TakeAll( TestContext.Current.CancellationToken));
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task NotifyDisabled_StillDelivers()
        {
            await using var flow = new FlowSource();
            var expected = Enumerable.Range(1, 100).ToArray();

            flow.On(expected).EmitAsyncProducator().Sink(out var queue, notify: false);

            await flow.ExecuteAsync(TestContext.Current.CancellationToken);

            Assert.Equal(expected, queue.TakeAll( TestContext.Current.CancellationToken));
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task AsyncEnumerableSource_Delivers()
        {
            await using var flow = new FlowSource();
            var expected = new[] { 1, 2, 3 };

            flow.On(expected.ToAsyncEnumerable()).EmitAsyncProducator().Sink(out var queue);

            await flow.ExecuteAsync(TestContext.Current.CancellationToken);

            Assert.Equal(expected, queue.TakeAll( TestContext.Current.CancellationToken));
        }
    }
}
