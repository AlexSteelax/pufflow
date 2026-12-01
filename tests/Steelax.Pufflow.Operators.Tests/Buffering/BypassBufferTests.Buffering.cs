namespace Steelax.Pufflow.Operators.Tests.Buffering;

public static partial class BypassBufferTests
{
    public sealed class Buffering
    {
        [Fact(Timeout = TimeoutMs)]
        public async Task FastSource_YieldsAllItemsInOrder()
        {
            // A small source passes through the buffer unchanged, in arrival order.
            await using var flow = new FlowSource();
            var results = await RunAsync([1, 2, 3, 4, 5], capacity: 2, flow, TestContext.Current.CancellationToken);

            Assert.Equal([1, 2, 3, 4, 5], results);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task EmptySource_YieldsNothing()
        {
            await using var flow = new FlowSource();
            var results = await RunAsync([], capacity: 2, flow, TestContext.Current.CancellationToken);

            Assert.Empty(results);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task SourceLargerThanBuffer_AllItemsDelivered()
        {
            // The writer blocks on the full buffer (backpressure) and resumes as the reader drains it.
            await using var flow = new FlowSource();
            var results = await RunAsync(Enumerable.Range(0, 100), capacity: 2, flow, TestContext.Current.CancellationToken);

            Assert.Equal(Enumerable.Range(0, 100), results);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task CapacityOfOne_SequentialDelivery()
        {
            // A capacity of one still delivers every item exactly once, in order.
            await using var flow = new FlowSource();
            var results = await RunAsync(Enumerable.Range(0, 20), capacity: 1, flow, TestContext.Current.CancellationToken);

            Assert.Equal(Enumerable.Range(0, 20), results);
        }

        [Fact]
        public async Task WriteDrivenSource_AllItemsDelivered()
        {
            // The dynamic channel harness (out-writer injection) delivers the same contract as the static source.
            var result = await CollectAsync(capacity: 2, Enumerable.Range(0, 20));

            Assert.Equal(Enumerable.Range(0, 20), result);
        }
    }
}
