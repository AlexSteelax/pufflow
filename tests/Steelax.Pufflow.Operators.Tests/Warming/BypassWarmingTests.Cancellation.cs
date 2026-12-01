using Steelax.Pufflow.Operators.Warming;
using Steelax.Pufflow.Progress;
using Steelax.Pufflow.Sdk.Test;

namespace Steelax.Pufflow.Operators.Tests.Warming;

/// <summary>Tests of the cancellation path: stopping the pipeline must complete the output buffer.</summary>
public static partial class BypassWarmingTests
{
    public sealed class Cancellation
    {
        [Fact(Timeout = 1_000)]
        public async Task CancelWhileJobPending_CompletesBuffer()
        {
            // The warm job never completes: the warming loop sleeps on the fan-in waiting for it.
            var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var job = new WarmingHelper.TcsJob(tcs);
            var policy = new WarmingHelper.PredicatePolicy(WarmEvenOnly); // warms key 2

            var flow = new FlowSource();

            var options = new WarmOptions
            {
                MaxConcurrency = 1,
                MaxQueued = 8,
                BatchCapacity = 4,
                SegmentTtl = TimeSpan.FromMilliseconds(100),
                QueueWeightLimit = 1000,
            };

            flow
                .On([new Carrier<int>(2, Watermark.From(20))]).EmitAsyncConsumator()
                .Warming(options)
                .For<int>()
                .Of<int, string>()
                .Use<ValueToKeyMapper, QueueAccumulator>()
                .Prefetch(new WarmingHelper.ManualJobFactory(() => job), policy)
                .Sink(out var queue);

            // Start the pipeline: background tasks begin (the warming loop via RegisterBackground and the
            // sink). ExecuteAsync waits for their completion, so keep it in the background.
            var execution = flow.ExecuteAsync(TestContext.Current.CancellationToken);

            // Wait for the warm job to start — by then the loop is asleep waiting.
            Assert.WaitUntil(() => job.Started, TestContext.Current.CancellationToken);

            // Stop the pipeline in the correct order: cancel the flow token first, let the background tasks
            // unwind cleanly (the loop exits on the canceled token and completes the output in finally),
            // wait for ExecuteAsync to finish, and only then dispose the source. The flow surfaces the
            // cancellation as an AggregateException wrapping the OperationCanceledException.
            flow.Context.TryCancel(new OperationCanceledException());
            await Assert.ThrowsAsync<AggregateException>(() => execution);
            await flow.DisposeAsync();
            
            // The buffer must be completed (in finally) — IsCompleted reports true once the flow unwinds.
            Assert.True(queue.IsCompleted);
        }
    }
}
