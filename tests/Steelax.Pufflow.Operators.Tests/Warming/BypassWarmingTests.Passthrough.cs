using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Tests.Warming;

/// <summary>Tests of the passthrough path: non-warmable values and the covering progress watermark.</summary>
public static partial class BypassWarmingTests
{
    public sealed class Passthrough
    {
        [Fact(Timeout = 1_000)]
        public async Task WarmableAll_ReleaseValuesInOrder_ThenFinalProgressWatermark()
        {
            // A full warmed batch (BatchCapacity = 4 keys): every key is warmable, so no value passes
            // through directly — each is released as its own accumulated group. With a queue accumulator
            // the output is the input itself (every value released exactly once, in order), with the
            // covering progress closing on the input maximum.
            var input = SeqValues(
                (1, 10),
                (3, 30),
                (5, 50),
                (6, 60));

            await using var flow = new FlowSource();
            var policy = new WarmingHelper.PredicatePolicy(static _ => true);

            var results = await RunAsync<int, QueueAccumulator>(
                new WarmingHelper.SyncJobFactory(),
                policy,
                input,
                flow,
                DefaultOptions(),
                TestContext.Current.CancellationToken);

            Assert.CarrierEqual(input, results.OnlyPassthroughAndAccumulated());
            Assert.True(IsLastProgress(results), "watermark should be the last item");
        }

        [Fact(Timeout = 1_000)]
        public async Task WarmableNever_AllValuesPassThrough_NoGroups()
        {
            var input = SeqValues(
                (1, 10),
                (3, 30),
                (5, 50));

            await using var flow = new FlowSource();
            // Nothing is ever warmable — every value must pass straight through, no groups, no warming.
            var policy = new WarmingHelper.PredicatePolicy(static _ => false);

            var results = await RunAsync<string, ListAccumulator>(
                new WarmingHelper.SyncJobFactory(),
                policy,
                input,
                flow,
                DefaultOptions(),
                TestContext.Current.CancellationToken);

            // The passthrough projection reproduces the input: values in order, progress faithful.
            Assert.CarrierEqual(input, results.OnlyPassthrough());
            Assert.Empty(Groups(results));
        }

        [Fact(Timeout = 2_000)]
        public async Task WarmablePartial_ReleaseInOrder_WhenTtlElapses()
        {
            // Only three values (BatchCapacity = 4): a partial batch that is never filled by size.
            // It must be sealed and released by the segment TTL, not hang until the warm batch completes.
            var input = SeqValues(
                (1, 10),
                (3, 30),
                (5, 50));

            var options = DefaultOptions() with { SegmentTtl = TimeSpan.FromMilliseconds(50) };

            await using var flow = new FlowSource();
            var policy = new WarmingHelper.PredicatePolicy(static _ => true);

            var results = await RunAsync<int, QueueAccumulator>(
                new WarmingHelper.SyncJobFactory(),
                policy,
                input,
                flow,
                options,
                TestContext.Current.CancellationToken);

            Assert.CarrierEqual(input, results.OnlyPassthroughAndAccumulated());
            Assert.True(IsLastProgress(results), "watermark should be the last item");
        }

        [Fact(Timeout = 2_000)]
        public async Task MixedMode_WithDelayedJobs_ProgressFaithful()
        {
            // Mixed stream with delayed warm jobs: odd values pass through, even values are held back and
            // released as queue groups when their job completes. Passthrough values may flow ahead of the
            // held-back warmable ones (value order is not preserved), but the progress must stay faithful:
            // a later passthrough can never overtake a held-back value's watermark.
            var input = SeqValues(
                (1, 10),
                (2, 20),
                (3, 30),
                (4, 40),
                (5, 50),
                (6, 60));

            await using var flow = new FlowSource();
            var policy = new WarmingHelper.PredicatePolicy(WarmEvenOnly);

            var results = await RunAsync<int, QueueAccumulator>(
                new WarmingHelper.DelayedJobFactory(20),
                policy,
                input,
                flow,
                DefaultOptions() with { BatchCapacity = 2 },
                TestContext.Current.CancellationToken);

            // Every value is delivered exactly once (as a passthrough or a queue group).
            Assert.Equal(6, Values(results).Length + Groups(results).Length);

            // The real progress watermarks are non-decreasing and close on the input maximum.
            var real = ProgressTuple(results).Where(static w => !w.IsNothing).ToArray();
            Assert.NotEmpty(real);
            Assert.OrderIncreasing(real, false);
            Assert.Equal(Watermark.From(60), real.Max());
        }
    }
}
