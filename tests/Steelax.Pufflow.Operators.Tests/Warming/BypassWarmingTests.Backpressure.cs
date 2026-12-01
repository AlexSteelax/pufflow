using Steelax.Pufflow.Sdk.Test;
using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Operators.Tests.Warming;

/// <summary>Tests of the backpressure behavior: slow producers and a gated sink must not lose data.</summary>
public static partial class BypassWarmingTests
{
    public sealed class Backpressure
    {
        [Fact(Timeout = 5_000)]
        public async Task SourceBackpressure_SlowProducer_LingerFlushesPartialBatches()
        {
            var seq = new ManualSeq<int>(capacity: 16, hold: true, TestContext.Current.CancellationToken);
            await using var flow = new FlowSource();

            flow.On(seq.ReadAllAsync()).EmitAsyncConsumator()
                .Warming(DefaultOptions() with { SegmentTtl = TimeSpan.FromMilliseconds(20) })
                .For<int>()
                .Of<int, string>()
                .Use<ValueToKeyMapper, QueueAccumulator>()
                .Prefetch(new WarmingHelper.SyncJobFactory(), new WarmingHelper.PredicatePolicy(static _ => true))
                .Sink(out var queue);

            // Start before writing: a bounded source must not be written before the pipeline consumes it.
            var runTask = flow.ExecuteAsync(TestContext.Current.CancellationToken);

            // The producer's internal delay is the source-side backpressure: values arrive with gaps that
            // let the linger seal the partial batch between them.
            for (var i = 1; i <= 5; i++)
            {
                await seq.EnqueueAsync(i, i * 10);
                await Task.Delay(30, TestContext.Current.CancellationToken);
            }

            seq.Complete();
            await runTask;

            var output = queue.TakeAll(TestContext.Current.CancellationToken);

            // Every value is released as its own group (each partial batch flushed by the linger),
            // reproducing the input.
            Assert.CarrierEqual(seq.Snapshot(), output.OnlyPassthroughAndAccumulated());
        }

        [Fact(Timeout = 5_000)]
        public async Task SinkBackpressure_PeriodicControl_AllDelivered()
        {
            var input = SeqValues(
                (1, 10), (2, 20), (3, 30), (4, 40),
                (5, 50), (6, 60), (7, 70), (8, 80));

            await using var flow = new FlowSource();
            await using var throttle = new Throttle(
                TimeSpan.FromMilliseconds(5), TestContext.Current.CancellationToken);
            throttle.Resume();

            flow.On(input).EmitAsyncConsumator()
                .Warming(DefaultOptions() with { BatchCapacity = 2 })
                .For<int>()
                .Of<int, string>()
                .Use<ValueToKeyMapper, QueueAccumulator>()
                .Prefetch(new WarmingHelper.SyncJobFactory(), new WarmingHelper.PredicatePolicy(static _ => true))
                .Sink(out var queue, moveNext: throttle);

            await flow.ExecuteAsync(TestContext.Current.CancellationToken);
            var output = queue.TakeAll(TestContext.Current.CancellationToken);

            // The gated sink accepts one item per cadence — the pipeline absorbs the backpressure through
            // its spool and still reproduces the input faithfully.
            Assert.CarrierEqual(input, output.OnlyPassthroughAndAccumulated());
        }
    }
}
