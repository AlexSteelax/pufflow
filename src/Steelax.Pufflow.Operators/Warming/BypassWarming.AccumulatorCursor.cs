using System.Diagnostics.CodeAnalysis;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Warming;

internal sealed partial class BypassWarming<TKey, TValue, TGroup, TWarm, TKeySelector, TAccumulator>
{
    /// <summary>
    ///     A resumable drain view over an <see cref="AccumulatorEntry" /> for a single key: takes groups from the
    ///     live entry (so values appended while the drain is in progress are still accounted), releases the
    ///     entry's covering watermark after the groups, and exposes the key and entry so the caller can remove the
    ///     key and return the entry to the pool once fully drained.
    /// </summary>
    private struct AccumulatorCursor(TKey key, AccumulatorEntry entry, Watermark covering)
    {
        private AccumulatorEntry? _entry = entry;
        private Watermark _covering = covering;

        public AccumulatorCursor(Watermark covering) : this(default!, null!, covering) { }

        /// <summary>Indicates whether a key's drain is in progress (groups or covering pending).</summary>
        public readonly bool IsActive => _entry is not null;

        /// <summary>The key being drained; used to remove it from the delayed dictionary on completion.</summary>
        public readonly TKey Key => key;

        /// <summary>Indicates whether the entry's covering watermark is pending release after its groups.</summary>
        public readonly bool HasCovering => !_covering.IsNothing;

        /// <summary>Takes the next group from the live entry, releasing its weight clamped to the balance.</summary>
        public bool TryTake([MaybeNullWhen(false)] out TGroup item, out int weight) => _entry!.TryTake(out item, out weight);

        /// <summary>Takes the covering watermark (once); valid only when <see cref="HasCovering" />.</summary>
        public Watermark TakeCovering()
        {
            var covering = _covering;
            _covering = Watermark.Nothing;
            return covering;
        }

        public void Return(Stack<AccumulatorEntry> pool, int maxPooledEntries)
        {
            _entry?.Return(pool, maxPooledEntries);
            _entry = null;
        }
    }
}
