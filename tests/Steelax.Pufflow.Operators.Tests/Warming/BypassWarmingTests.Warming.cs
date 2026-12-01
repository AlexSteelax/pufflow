using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Tests.Warming;

/// <summary>Tests of the core warming flow: warmable keys are held back and released as groups.</summary>
public static partial class BypassWarmingTests
{
    public sealed class Warming
    {
        [Fact(Timeout = 1_000)]
        public async Task WarmableValues_ProduceGroups_AndWatermark()
        {
            var input = SeqValues(
                (2, 20),
                (4, 40));

            await using var flow = new FlowSource();
            var policy = new WarmingHelper.PredicatePolicy(WarmEvenOnly); // warm even keys (2, 4)

            var results = await RunAsync<string, ListAccumulator>(
                new WarmingHelper.SyncJobFactory(),
                policy,
                input,
                flow,
                DefaultOptions() with { BatchCapacity = 2 },
                TestContext.Current.CancellationToken);

            Assert.Equal(new[] { "2", "4" }, Groups(results));
            
            Assert.Contains(results, static r => !r.HasValue);
            Assert.Equal(2, WarmedKeys(results).Length);
        }

        [Fact(Timeout = 1_000)]
        public async Task Mixed_PassthroughAndWarmable_AllEmitted()
        {
            var input = SeqValues(
                (1, 10), // passthrough
                (2, 20), // warm
                (3, 30), // passthrough
                (4, 40)); // warm

            await using var flow = new FlowSource();
            var policy = new WarmingHelper.PredicatePolicy(WarmEvenOnly);

            var results = await RunAsync<string, ListAccumulator>(
                new WarmingHelper.SyncJobFactory(),
                policy,
                input,
                flow,
                DefaultOptions() with { BatchCapacity = 2 },
                TestContext.Current.CancellationToken);

            Assert.Equal(new[] { 1, 3 }, Values(results));
            Assert.Equal(new[] { "2", "4" }, Groups(results));
        }

        [Fact(Timeout = 1_000)]
        public async Task EmptySource_CompletesImmediately()
        {
            await using var flow = new FlowSource();

            var results = await RunAsync<string, ListAccumulator>(
                new WarmingHelper.SyncJobFactory(),
                new WarmingHelper.PredicatePolicy(WarmEvenOnly),
                [],
                flow,
                DefaultOptions(),
                TestContext.Current.CancellationToken);

            Assert.Empty(results);
        }

        [Fact(Timeout = 5_000)]
        public async Task WarmOnce_RepeatedKeys_EachWarmedExactlyOnce()
        {
            // Each key appears twice. With a warm-once policy (DefaultPolicy), the processor must notify the
            // policy via OnWarm when a key completes warming, so a repeated key is never re-warmed: each of
            // the 4 keys is warmed exactly once, and all 8 values are still delivered.
            var input = Enumerable.Range(0, 4)
                .SelectMany(static i => new[] { i, i })
                .Select((value, index) => new Carrier<int>(value, Watermark.From((long)index * 10)))
                .ToArray();

            await using var flow = new FlowSource();

            var results = await RunAsync<string, ListAccumulator>(
                new WarmingHelper.SyncJobFactory(),
                new WarmingHelper.DefaultPolicy(),
                input,
                flow,
                DefaultOptions() with { BatchCapacity = 2 },
                TestContext.Current.CancellationToken);

            var warmedKeys = WarmedKeys(results);

            // Each key is warmed exactly once — no re-warm of a just-released key.
            Assert.Equal(4, warmedKeys.Length);
            Assert.Equal(Enumerable.Range(0, 4), warmedKeys.Order());

            // Each warmed key produces exactly one accumulated group (its repeated values either join that
            // group or pass through once warmed, depending on drain timing — the group count is stable).
            Assert.Equal(4, Groups(results).Length);
        }
    }
}
