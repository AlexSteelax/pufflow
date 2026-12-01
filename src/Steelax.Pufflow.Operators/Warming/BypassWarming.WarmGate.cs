using System.Runtime.CompilerServices;
using Steelax.Pufflow.Operators.Grouping;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Warming;

internal sealed partial class BypassWarming<TKey, TValue, TGroup, TWarm, TKeySelector, TAccumulator>
{
    /// <summary>
    ///     The delayed-warming buffer of a <see cref="BypassWarming{TKey,TValue,TGroup,TWarm,TKeySelector,TAccumulator}" />:
    ///     the per-key <typeparamref name="TAccumulator" /> buffers (see <see cref="IWeightedBuffer{TIn,TOut}" />),
    ///     the warming <see cref="BatchDispatcher{TKey,TWarm,THasher}" /> and the weight budget that coarsely
    ///     bounds the held-back values.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         A single write entry point (<see cref="Append(TKey, in Carrier{TValue})" />) routes each value: an already-held key is
    ///         accumulated into its buffer, a fresh warmable key is placed on the warming pipeline. The
    ///         registration order keeps the delayed queue and the dispatcher consistent — a key is registered
    ///         with the dispatcher before it enters the delayed buffer, so a key can never be held back without
    ///         its batch. Completed results are drained through a pure pull surface
    ///         (<see cref="TryTakeResult" />) that releases the held weight as groups are handed out.
    ///     </para>
    ///     <para>
    ///         An <see cref="AccumulatorEntry" /> stays in the delayed dictionary for the whole drain of its key:
    ///         values appended while the drain is in progress join the same live entry (their weight is charged and
    ///         released against the shared balance). The entry is removed and returned to the pool only when its
    ///         groups and covering watermark have been fully emitted.
    ///     </para>
    ///     <para>
    ///         The warming policy lives inside the gate: <see cref="IWarmPolicy{TKey}.ShouldWarm" /> decides
    ///         whether a fresh key is placed on the pipeline, and <see cref="IWarmPolicy{TKey}.OnWarm" /> is
    ///         raised when a key's completed result is handed out. The policy never sees warm data — it stays an
    ///         identity-only lifecycle contract.
    ///     </para>
    ///     <para>
    ///         The weight budget is a <em>soft</em> guard: the dispatcher ring is the real hard bound. The gate
    ///         charges the budget on append and releases it on take, clamped to the per-key balance; the residual
    ///         is released when a key's drain completes, so the budget self-corrects per key and cannot stall the
    ///         process even if the buffer misreports weights.
    ///     </para>
    ///     <para>
    ///         Completed entries are recycled through a bounded, single-threaded pool (the
    ///         <c>maxPooledEntries</c> option): only the consumer loop touches it, and it is compacted (cleared)
    ///         whenever the delayed queue drains to empty, so idle periods release the retained buffers.
    ///     </para>
    /// </remarks>
    private struct WarmGate : IAsyncDisposable
    {
        private readonly Stack<AccumulatorEntry> _pool;
        private readonly int _poolSize;
        private readonly BatchDispatcher<TKey, TWarm, TKeySelector> _dispatcher;
        private readonly IWarmPolicy<TKey> _policy;
        private readonly SwissDictionary<TKey, AccumulatorEntry, TKeySelector> _delayed;
        private readonly long _weightLimit;
        private long _weight;

        private Watermark _draft;
        private AccumulatorCursor _cursor;

        /// <summary>Initializes the gate over a dispatcher, a policy, the weight budget and the pool bound.</summary>
        public WarmGate(
            BatchDispatcher<TKey, TWarm, TKeySelector> dispatcher,
            IWarmPolicy<TKey> policy,
            long weightLimit,
            int maxPooledEntries)
        {
            _pool = new Stack<AccumulatorEntry>(maxPooledEntries);
            _poolSize = maxPooledEntries;
            _dispatcher = dispatcher;
            _policy = policy;
            _delayed = new SwissDictionary<TKey, AccumulatorEntry, TKeySelector>();
            _weightLimit = weightLimit;

            _weight = 0;
            _draft = default;
        }

        /// <summary>Indicates whether any values are held back or any warming work is in flight.</summary>
        [PublicAPI]
        public readonly bool HasAnyEntry => !(_draft.IsNothing && _delayed.Count == 0 && !_dispatcher.HasAnyJob);

        /// <summary>The outcome of a write attempt.</summary>
        public enum Decision
        {
            /// <summary>The value (or bare watermark) is forwarded unchanged — nothing is held back.</summary>
            Passthrough,

            /// <summary>The value is forwarded without its watermark (progress is held back in the draft).</summary>
            ValueOnlyPassthrough,

            /// <summary>The value cannot be accepted right now (budget or dispatcher pressure).</summary>
            Backpressure,

            /// <summary>The value was buffered into a held or freshly placed key.</summary>
            Accumulated
        }

        [PublicAPI]
        public Decision Append(Watermark watermark)
        {
            // With no delayed values there is nothing to hold the watermark back for.
            if (_delayed.Count == 0)
                return Decision.Passthrough;

            _draft = _draft.Max(watermark);
                
            return Decision.Accumulated;
        }

        /// <summary>
        ///     Routes a value into the gate: appends it to an already-held key's buffer, or places a fresh
        ///     warmable key on the warming pipeline and buffers its first value.
        /// </summary>
        /// <remarks>
        ///     The stored <see cref="AccumulatorEntry" /> is a shared object: the write side and the drain cursor
        ///     mutate the same instance, so the weight balance stays live while values are still appended during
        ///     the drain. A fresh key is registered with the dispatcher before it enters the delayed dictionary;
        ///     rejections (not warmable, over budget, dispatcher full) never create an entry.
        /// </remarks>
        [PublicAPI]
        public Decision Append(TKey key, scoped in Carrier<TValue> item)
        {
            if (item is { HasValue: false })
            {
                // With no delayed values there is nothing to hold the watermark back for.
                if (_delayed.Count == 0)
                    return Decision.Passthrough;

                _draft = _draft.Max(item.Watermark);
                
                return Decision.Accumulated;
            }

            var overlimit = _weight >= _weightLimit;

            if (_delayed.TryGetValue(key, out var entry))
            {
                if (overlimit)
                    return Decision.Backpressure;

                // Hold the watermark here; the read side hands out the draft when needed.
                _draft = _draft.Max(item.Watermark);

                _weight += entry!.Append(item.Value);

                return Decision.Accumulated;
            }

            if (!_policy.ShouldWarm(key))
            {
                if (_delayed.Count == 0)
                    return Decision.Passthrough;

                _draft = _draft.Max(item.Watermark);
                
                return Decision.ValueOnlyPassthrough;
            }

            if (overlimit)
                return Decision.Backpressure;

            var draft = _draft.Max(item.Watermark);

            // Register with the dispatcher first, so a key never sits in the delayed buffer without a batch.
            if (!_dispatcher.TryAdd(key, draft))
                return Decision.Backpressure;

            var fresh = GetEntry();
            _weight += fresh.Append(item.Value);
            _delayed.Add(key, fresh);
            _draft = default;

            return Decision.Accumulated;
        }

        /// <summary>
        ///     Takes the next output item: a group of the in-progress key drain, the key's covering watermark, a
        ///     warmed-key notification, or a bare watermark. A pure pull — each call produces exactly one item, and
        ///     the parked item (if the downstream output is full) lives in the caller's spool, not here.
        /// </summary>
        [PublicAPI]
        public bool TryTakeResult(out Carrier<WarmOutput<TKey, TValue, TGroup, TWarm>> item)
        {
            // 1. Resume the in-progress drain of the current key's live entry.
            if (_cursor.IsActive)
            {
                if (_cursor.TryTake(out var group, out var released))
                {
                    _weight -= released;
                    item = GroupedItem(group);
                    return true;
                }

                // The accumulator is exhausted — release the residual weight (already in `released`).
                _weight -= released;
                
                // Fully drained — remove the key and return the entry to the pool.
                _delayed.Remove(_cursor.Key);
                _cursor.Return(_pool, _poolSize);
            }
            
            // The covering watermark is released after the groups.
            if (_cursor.HasCovering)
            {
                item = BareItem(_cursor.TakeCovering());
                return true;
            }

            // 2. The next ready result.
            if (_dispatcher.NextResult())
            {
                Debug.Assert(!_cursor.IsActive);
                Debug.Assert(!_cursor.HasCovering);
                
                switch (_dispatcher.GetResult(out var key, out var warm, out var watermark))
                {
                    case WarmResult.KeyOnly:
                    {
                        _policy.OnWarm(key!);
                        _cursor = _delayed.TryGetValue(key!, out var entry)
                            ? entry!.AsCursorable(key!, watermark)
                            : new AccumulatorCursor(watermark);

                        item = WarmedItem(key!);
                        return true;
                    }
                    case WarmResult.KeyValuePair:
                    {
                        _policy.OnWarm(key!);
                        _cursor = _delayed.TryGetValue(key!, out var entry)
                            ? entry!.AsCursorable(key!, watermark)
                            : new AccumulatorCursor(watermark);

                        item = WarmedItem(key!, warm!);
                        return true;
                    }
                    case WarmResult.WatermarkOnly:
                        item = BareItem(watermark);
                        return true;
                }
            }

            // 3. Final draft flush.
            if (_delayed.Count == 0 && !_draft.IsNothing)
            {
                item = BareItem(_draft);
                _draft = Watermark.Nothing;
                _pool.Clear();
                _dispatcher.CompactPool();
                return true;
            }

            item = default;
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool ForceAssign() => _dispatcher.ForceAssign();

        /// <summary>Takes an entry from the pool (or creates one).</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private AccumulatorEntry GetEntry()
        {
            if (!_pool.TryPop(out var entry))
                entry = new AccumulatorEntry();

            return entry;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static Carrier<WarmOutput<TKey, TValue, TGroup, TWarm>> GroupedItem(TGroup group) =>
            new(WarmOutput<TKey, TValue, TGroup, TWarm>.Grouped(group), Watermark.Nothing);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static Carrier<WarmOutput<TKey, TValue, TGroup, TWarm>> WarmedItem(TKey key, TWarm warm) =>
            new(WarmOutput<TKey, TValue, TGroup, TWarm>.Warmed(key, warm), Watermark.Nothing);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static Carrier<WarmOutput<TKey, TValue, TGroup, TWarm>> WarmedItem(TKey key) =>
            new(WarmOutput<TKey, TValue, TGroup, TWarm>.Warmed(key), Watermark.Nothing);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static Carrier<WarmOutput<TKey, TValue, TGroup, TWarm>> BareItem(Watermark watermark) =>
            new(watermark);

        public ValueTask DisposeAsync() => _dispatcher.DisposeAsync();
    }
}
