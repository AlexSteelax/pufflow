namespace Steelax.Pufflow.Operators.Tests.Buffering;

public static partial class BypassBufferTests
{
    public sealed class Faults
    {
        [Fact]
        public async Task FaultedSource_RethrowsCompletionError()
        {
            // Items already written before the fault are delivered; the completion error supplied by the push
            // side surfaces as a pipeline fault (the pull sink faults on the read).
            var ex = new InvalidOperationException("source error");
            var (flow, seq, queue) = BuildPipeline(capacity: 4, hold: false, TestContext.Current.CancellationToken);

            await seq.EnqueueAsync(1);
            await seq.EnqueueAsync(2);
            seq.Complete(ex);

            await using var _ = flow;

            var thrown = await Assert.ThrowsAsync<AggregateException>(
                () => flow.ExecuteAsync(TestContext.Current.CancellationToken));
            Assert.Contains(ex, thrown.InnerExceptions);

            Assert.Equal([1, 2], queue.TakeAll(TestContext.Current.CancellationToken).Select(static c => c.Value));
        }
    }
}
