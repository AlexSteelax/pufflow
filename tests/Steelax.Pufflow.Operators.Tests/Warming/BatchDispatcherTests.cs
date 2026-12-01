using Steelax.Pufflow.Operators.Warming;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Tests.Warming;

/// <summary>
///     Unit tests for the <see cref="BatchDispatcher{TKey,TWarm,THasher}" /> class: batch buffering and
///     sealing, bounded concurrent job assignment, head-of-line emission and the pull-iterator result
///     contract. The concrete test cases live in grouped partial files (<c>Constructor</c>, <c>Warming</c>,
///     <c>Backpressure</c>, <c>Ordering</c>, <c>ForceAssign</c>, <c>Faults</c>, <c>Disposal</c>, <c>Scale</c>);
///     shared test doubles come from <see cref="WarmingHelper" />.
/// </summary>
public static partial class BatchDispatcherTests
{
    private static BatchDispatcher<int, string, DefaultHasher<int>> Create(
        IJobFactory<int, string>? jobFactory = null,
        Action? onReady = null,
        int batchCapacity = 2,
        int maxConcurrency = 2,
        int maxQueued = 4,
        float maxPooledJobsRatio = 0.5f)
    {
        var dispatcher = new BatchDispatcher<int, string, DefaultHasher<int>>(
            batchCapacity, maxConcurrency, maxQueued, maxPooledJobsRatio,
            jobFactory ?? new WarmingHelper.SyncJobFactory());

        if (onReady is not null)
            dispatcher.OnAnyReady += onReady;

        return dispatcher;
    }

    private static void AddKeys(BatchDispatcher<int, string, DefaultHasher<int>> dispatcher, params int[] keys)
    {
        foreach (var key in keys)
        {
            if (!dispatcher.TryAdd(key, Watermark.From(key * 10L)))
                throw new InvalidOperationException($"Cannot add key {key}");
        }
    }

    /// <summary>Drains every currently ready result iteration into a list of named iterations.</summary>
    private static List<(WarmResult State, int Key, string? Value, Watermark Watermark)> Drain(
        BatchDispatcher<int, string, DefaultHasher<int>> dispatcher)
    {
        var results = new List<(WarmResult State, int Key, string? Value, Watermark Watermark)>();

        while (dispatcher.NextResult())
        {
            var state = dispatcher.GetResult(out var key, out var value, out var watermark);
            results.Add((state, key, value, watermark));
        }

        return results;
    }
}
