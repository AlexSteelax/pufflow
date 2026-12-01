using Microsoft.Extensions.ObjectPool;
using Steelax.Pufflow.Operators.Grouping;
using Steelax.Pufflow.Operators.Transforms;
using Steelax.Pufflow.Operators.Warming;
using Steelax.Pufflow.Progress;
using Steelax.Pufflow.Sdk.Test;

namespace Steelax.Pufflow.Operators.Tests.Warming;

/// <summary>
///     Black-box tests for the warming operator (wired through <c>WarmingBuilder</c>): a source enumerator is
///     pushed through the warming pipeline (<c>For</c>/<c>Of</c>/<c>Use</c>/<c>Prefetch</c>) and the resulting
///     <see cref="WarmOutput{TKey,TValue,TGroup,TWarm}" /> stream is observed.
/// </summary>
public static partial class BypassWarmingTests
{
    private const int NoLingerMs = 60_000;

    /// <summary>Default tuning for the black-box tests: a very large TTL so batches are only sealed by size.</summary>
    private static WarmOptions DefaultOptions() => new WarmOptions
    {
        MaxConcurrency = 1,
        MaxQueued = 8,
        BatchCapacity = 4,
        SegmentTtl = TimeSpan.FromMilliseconds(NoLingerMs),
        QueueWeightLimit = 1000,
    };

    /// <summary>Runs the input through the warming pipeline and drains the output.</summary>
    private static async Task<List<Carrier<WarmOutput<int, int, TGroup, string>>>> RunAsync<TGroup, TAccumulator>(
        IJobFactory<int, string> jobFactory,
        IWarmPolicy<int> policy,
        IReadOnlyList<Carrier<int>> input,
        FlowSource flow,
        WarmOptions options,
        CancellationToken cancellationToken)
        where TAccumulator : struct, IWeightedBuffer<int, TGroup>, IResettable
    {
        flow
            .On(input).EmitAsyncConsumator()
            .Warming(options)
            .For<int>()
            .Of<TGroup, string>()
            .Use<ValueToKeyMapper, TAccumulator>()
            .Prefetch(jobFactory, policy)
            .Sink(out var queue);

        await flow.ExecuteAsync(cancellationToken);

        return queue.TakeAll(cancellationToken).ToList();
    }

    private static Carrier<int>[] SeqValues(params (int Value, long Watermark)[] items) =>
        items.Select(static item => new Carrier<int>(item.Value, Watermark.From(item.Watermark))).ToArray();

    private static int[] Values<TGroup>(IReadOnlyList<Carrier<WarmOutput<int, int, TGroup, string>>> results) =>
        results.Where(static r => r is { HasValue: true, Value.State: WarmOutputState.Passthrough })
            .Select(static r => r.Value.Passthrough).ToArray();

    private static TGroup[] Groups<TGroup>(IReadOnlyList<Carrier<WarmOutput<int, int, TGroup, string>>> results) =>
        results.Where(static r => r is { HasValue: true, Value.State: WarmOutputState.Accumulated })
            .Select(static r => r.Value.Accumulated).ToArray();

    private static int[] WarmedKeys<TGroup>(IReadOnlyList<Carrier<WarmOutput<int, int, TGroup, string>>> results) =>
        results.Where(static r => r is { HasValue: true, Value.State: WarmOutputState.Warmed or WarmOutputState.WarmedValue })
            .Select(static r => r.Value.State == WarmOutputState.Warmed
                ? r.Value.WarmedKey
                : r.Value.WarmedValue.Key).ToArray();

    private static Watermark[] ProgressTuple<TGroup>(IReadOnlyList<Carrier<WarmOutput<int, int, TGroup, string>>> results) =>
        results.Select(static r => r.Watermark).Where(static w => !w.IsNothing).ToArray();

    private static bool IsLastProgress<TGroup>(IReadOnlyList<Carrier<WarmOutput<int, int, TGroup, string>>> results) =>
        results.Count > 0 && !results[^1].HasValue;

    /// <summary>The identity mapper/hasher for int keys.</summary>
    private readonly struct ValueToKeyMapper : IMapper<int, int>, IHashProvider<int>
    {
        public int Map(scoped in int item) => item;
        public int Hash(int key) => key.GetHashCode();
    }

    /// <summary>Collapse accumulator: buffers int values and emits a single string group on drain.</summary>
    private struct ListAccumulator : IWeightedBuffer<int, string>, IResettable
    {
        private List<int>? _values;

        public int Append(int item)
        {
            (_values ??= []).Add(item);
            return 1;
        }

        public bool TryTake(out string item, out int weight)
        {
            if (_values is null || _values.Count == 0)
            {
                item = string.Empty;
                weight = 0;
                return false;
            }

            item = string.Join(",", _values);
            weight = _values.Count;
            _values.Clear();
            return true;
        }

        public bool TryReset()
        {
            _values?.Clear();
            return true;
        }
    }

    /// <summary>Honest queue accumulator: TValue == TGroup; each value is released exactly one at a time.</summary>
    private struct QueueAccumulator : IWeightedBuffer<int, int>, IResettable
    {
        private Queue<int>? _values;

        public int Append(int item)
        {
            (_values ??= new()).Enqueue(item);
            return 1;
        }

        public bool TryTake(out int item, out int weight)
        {
            if (_values is null || _values.Count == 0)
            {
                item = 0;
                weight = 0;
                return false;
            }

            item = _values.Dequeue();
            weight = 1;
            return true;
        }

        public bool TryReset()
        {
            _values?.Clear();
            return true;
        }
    }

    private static Func<int, bool> WarmEvenOnly => static key => key % 2 == 0;
}
