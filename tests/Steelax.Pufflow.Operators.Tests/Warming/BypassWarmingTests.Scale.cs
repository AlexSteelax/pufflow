using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Tests.Warming;

/// <summary>Scale tests: large streams with no loss, no duplication and preserved ordering.</summary>
public static partial class BypassWarmingTests
{
    public sealed class Scale
    {
        [Fact(Timeout = 5_000)]
        public async Task LargeInput_WithDelayedWarmJobs_AllDelivered()
        {
            // Large stream: each key appears once, even keys are warmed (delayed job),
            // odd keys pass through. Verifies no loss and correct output.
            const int n = 1_000;
            var input = Enumerable.Range(0, n)
                .Select(i => new Carrier<int>(i, Watermark.From(i)))
                .ToArray();

            await using var flow = new FlowSource();
            var policy = new WarmingHelper.PredicatePolicy(WarmEvenOnly); // warm even keys

            var results = await RunAsync<string, ListAccumulator>(
                new WarmingHelper.DelayedJobFactory(15),
                policy,
                input,
                flow,
                DefaultOptions(),
                TestContext.Current.CancellationToken);

            var values = Values(results);
            var groups = Groups(results);

            // Odd keys pass through (in source order), even keys are groups (in batch order).
            Assert.Equal(
                Enumerable.Range(0, n).Where(static i => i % 2 != 0),
                values);
            Assert.Equal(
                Enumerable.Range(0, n).Where(static i => i % 2 == 0).Select(static i => i.ToString()),
                groups);

            Assert.Contains(results, static r => !r.HasValue);
            Assert.Equal(n / 2, WarmedKeys(results).Length);
        }

        [Fact(Timeout = 1_000)]
        public async Task LargeInput_SyncJobs_SameCountOnOutput()
        {
            // Long distance: the output has exactly as many useful records (T0 passthrough +
            // T1 groups) as were fed in — nothing is lost or duplicated.
            const int n = 1_000;
            var input = Enumerable.Range(0, n)
                .Select(i => new Carrier<int>(i, Watermark.From(i)))
                .ToArray();

            await using var flow = new FlowSource();
            var policy = new WarmingHelper.PredicatePolicy(WarmEvenOnly); // warm even keys, odd ones pass through

            var results = await RunAsync<string, ListAccumulator>(
                new WarmingHelper.SyncJobFactory(),
                policy,
                input,
                flow,
                DefaultOptions(),
                TestContext.Current.CancellationToken);

            var values = Values(results);
            var groups = Groups(results);

            // Each even key produced a group, each odd key passed through; nothing was lost.
            Assert.Equal(n / 2, values.Length);
            Assert.Equal(n / 2, groups.Length);
            Assert.Equal(n, values.Length + groups.Length);

            // Passthrough order is preserved.
            Assert.Equal(Enumerable.Range(0, n).Where(static i => i % 2 != 0), values);

            // Groups were emitted in batch order.
            Assert.Equal(
                Enumerable.Range(0, n).Where(static i => i % 2 == 0).Select(static i => i.ToString()),
                groups);

            Assert.Contains(results, static r => !r.HasValue);
            Assert.Equal(n / 2, WarmedKeys(results).Length);
        }
    }
}
