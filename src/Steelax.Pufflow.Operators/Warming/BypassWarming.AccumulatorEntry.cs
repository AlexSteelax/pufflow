using System.Diagnostics.CodeAnalysis;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Warming;

internal sealed partial class BypassWarming<TKey, TValue, TGroup, TWarm, TKeySelector, TAccumulator>
{
    /// <summary>
    ///     The pooled per-key state in the delayed dictionary: the buffering instance (created once per entry and
    ///     reused across placements via the pool) and the live weight balance. A shared object — both the write
    ///     side (append) and the drain cursor mutate the same instance, so the weight balance stays live while
    ///     values are still appended during the drain. Owns the per-key weight accounting (charge on append,
    ///     release on take) and resets its instance for reuse.
    /// </summary>
    private sealed class AccumulatorEntry
    {
        /// <summary>The buffering instance drained by the cursor.</summary>
        private TAccumulator _instance = new();

        /// <summary>The live per-key weight balance (charged on append, released on take).</summary>
        private int _weight;

        /// <summary>Appends a value, charging the per-key weight balance; returns the added weight.</summary>
        public int Append(TValue value)
        {
            var added = _instance.Append(value);
            _weight += added;
            return added;
        }

        /// <summary>
        ///     Takes the next group, releasing its weight clamped to the balance; on exhaustion returns the
        ///     residual (which the caller releases so the budget self-corrects per key).
        /// </summary>
        public bool TryTake([MaybeNullWhen(false)] out TGroup item, out int released)
        {
            if (_instance.TryTake(out item, out var weight))
            {
                released = Math.Min(weight, _weight);
                _weight -= released;
                return true;
            }

            item = default!;
            released = _weight;
            _weight = 0;
            return false;
        }

        /// <summary>Binds a resumable drain cursor to this entry for <paramref name="key" />.</summary>
        public AccumulatorCursor AsCursorable(TKey key, Watermark covering) => new(key, this, covering);

        /// <summary>
        ///     Resets the buffering instance for reuse and returns this entry to the pool, respecting the pool
        ///     bound. Drops the entry when the pool is full.
        /// </summary>
        /// <exception cref="NotSupportedException">
        ///     Thrown when the buffering instance cannot be reset — pooled accumulators must be reusable, so a
        ///     reset failure is a contract violation.
        /// </exception>
        public void Return(Stack<AccumulatorEntry> pool, int maxPooledEntries)
        {
            _weight = 0;

            if (!_instance.TryReset())
                throw new NotSupportedException($"The accumulator '{typeof(TAccumulator)}' cannot be reset for reuse.");

            if (pool.Count < maxPooledEntries)
                pool.Push(this);
        }
    }
}
