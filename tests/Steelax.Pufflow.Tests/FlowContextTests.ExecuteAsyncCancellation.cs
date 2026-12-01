namespace Steelax.Pufflow.Tests;

public static partial class FlowContextTests
{
    public class ExecuteAsyncCancellation
    {
        [Fact(Timeout = 5_000)]
        public async Task ExternalCancellation_ShouldCancelContext()
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
            await using var source = new FlowSource();
            var ctx = source.Context;

            // A background task that waits for the context token, so ExecuteAsync does not complete on its own.
            _ = source.RegisterBackgroundProcess(() => Task.Delay(Timeout.InfiniteTimeSpan, ctx.Token));

            var runTask = source.ExecuteAsync(cts.Token);

            Assert.False(ctx.Token.IsCancellationRequested);

            await cts.CancelAsync();

            // The external cancellation cascades into the flow token: the background task is canceled and
            // ExecuteAsync faults with the cancellation.
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => runTask);
        }

        [Fact(Timeout = 5_000)]
        public async Task ContextCancellation_ShouldStopPipeline()
        {
            await using var source = new FlowSource();
            var ctx = source.Context;

            _ = source.RegisterBackgroundProcess(() => Task.Delay(Timeout.InfiniteTimeSpan, ctx.Token));

            var runTask = source.ExecuteAsync(TestContext.Current.CancellationToken);

            Assert.False(runTask.IsCompleted);

            Assert.True(ctx.TryCancel(new OperationCanceledException()));

            // Cancelling the context carries the root cause: the pipeline stops and the fault is surfaced
            // so the owner can tell an emergency stop from a normal (external-token) stop.
            await Assert.ThrowsAsync<AggregateException>(() => runTask);

            Assert.True(ctx.Token.IsCancellationRequested);
        }
    }
}