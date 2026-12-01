namespace Steelax.Pufflow.Operators.Tests.Buffering;

public static partial class BypassBufferTests
{
    public sealed class Concurrency
    {
        [Fact(Timeout = 10_000)]
        public async Task ConcurrentProducerConsumer_SmallLimit_NoLoss()
        {
            const int count = 500;
            var (flow, seq, queue) = BuildPipeline(capacity: 1, hold: false, TestContext.Current.CancellationToken);

            var runTask = flow.ExecuteAsync(TestContext.Current.CancellationToken);

            for (var i = 0; i < count; i++)
                await seq.EnqueueAsync(i);

            seq.Complete();

            await runTask;

            var collected = queue.TakeAll(TestContext.Current.CancellationToken).Select(static c => c.Value).ToList();

            Assert.Equal(count, collected.Count);
            Assert.Equal((long)count * (count - 1) / 2, collected.Sum(static x => (long)x));
        }

        [Fact(Timeout = 10_000)]
        public async Task ConcurrentProducerConsumer_InputMatchesOutput()
        {
            const int count = 1_000;
            var (flow, seq, queue) = BuildPipeline(capacity: 4, hold: false, TestContext.Current.CancellationToken);

            var runTask = flow.ExecuteAsync(TestContext.Current.CancellationToken);

            for (var i = 0; i < count; i++)
                await seq.EnqueueAsync(i);

            seq.Complete();

            await runTask;

            var collected = queue.TakeAll(TestContext.Current.CancellationToken).Select(static c => c.Value).ToList();

            Assert.Equal(count, collected.Count);
            Assert.Equal(Enumerable.Range(0, count), collected);
        }
    }
}
