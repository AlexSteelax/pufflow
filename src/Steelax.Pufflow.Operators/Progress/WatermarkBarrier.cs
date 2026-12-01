using System.Runtime.CompilerServices;
using Steelax.Pufflow.Progress;
using static Steelax.Toolkit.HighPerformance.AdvanceBitOperations;

namespace Steelax.Pufflow.Operators.Progress;


internal struct WatermarkBarrier
{
    private const int MaxSize = 32;
    
    private readonly int _count;
    
    // Bit flags of the watermarks set in the current round.
    private uint _round;
    // Bit flags of the completed sources.
    private uint _completed;

    // The maximum real watermark reported by any source (logical space): completed slots hold the
    // <see cref="Watermark.CompletedValue"/> sentinel, so the terminal marker must be tracked separately.
    private long _maxReal;
    
    private FastBuffer32 _collection;

    [PublicAPI]
    public WatermarkBarrier(int count)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(count, MaxSize);
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        
        // By default 0 for the first 'count' bits; the rest must always be 1.
        // Set the first 'count' bits and invert to obtain the required value.
        _round = ~OfFirstBits(count);
        _completed = ~OfFirstBits(count);
        
        _count = count;
        _maxReal = Watermark.NothingValue;
        
        _collection[..].Fill(Watermark.Nothing);
    }

    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Set(int index, Watermark watermark)
    {
        Debug.Assert(index >= 0, "Index must be non-negative.");
        Debug.Assert(index < _count, $"Index must be less {_count}.");
        Debug.Assert(_completed != uint.MaxValue, "All sources were completed");
        
        // A non-significant value is not counted toward the round (optimization).
        if (watermark.IsNothing)
            return;

        ref var current = ref GetUnchecked(ref _collection, index);

        Debug.Assert(watermark >= current, "Next watermark must be greater or equal of current.");
        
        // If the value didn't change (or is less, which is invalid), skip it for this round (optimization).
        if (watermark <= current)
            return;
        
        current = watermark;
        
        SetBit(ref _round, index);
    }

    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Complete(int index)
    {
        Debug.Assert(index >= 0, "Index must be non-negative.");
        Debug.Assert(index < _count, $"Index must be less {_count}.");
        
        // Exit early if the completion flag is already set: a re-signalled completion is a no-op.
        if (!TrySetBit(ref _completed, index))
            return;

        ref var current = ref GetUnchecked(ref _collection, index);

        // Capture the source's last real watermark before sealing the slot with the sentinel: the terminal
        // marker (emitted when every source has completed) is the maximum of the captured values.
        _maxReal = Math.Max(_maxReal, current);

        // Move the source's watermark above every real one so it drops out of minimum-reductions.
        current = Watermark.CompletedValue;

        // Adjust the current round; the round reset later accounts for this via the completed mask.
        SetBit(ref _round, index);
    }

    [PublicAPI]
    public bool IsCompleted
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => HasAllBits(_completed);
    }
    
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool HasCompleted(int index) => IsBitSet(_completed, index);

    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool NextRound(out Watermark watermark)
    {
        if (HasAllBits(_round))
        {
            // If all sources are completed, the minimum over incomplete ones is undefined; emit the maximum
            // instead. The maximum is tracked incrementally, so its cost does not matter.
            if (HasAllBits(_completed))
            {
                // Reset the round.
                _round = 0;
                watermark = Watermark.From(_maxReal);
            }
            else
            {
                // Reset the round (only active sources are kept).
                _round = _completed;
                watermark = FindMinWatermark(_collection[.._count]);
            }
            
            return true;
        }

        watermark = default;
        return false;
    }
    
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Watermark NextRound()
    {
        if (!HasAllBits(_round))
            return default;
        
        // If all sources are completed, the minimum over incomplete ones is undefined; emit the maximum
        // instead. The maximum is tracked incrementally, so its cost does not matter.
        if (HasAllBits(_completed))
        {
            // Reset the round.
            _round = 0;
            return Watermark.From(_maxReal);
        }

        // Reset the round (only active sources are kept).
        _round = _completed;
        return FindMinWatermark(_collection[.._count]);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static Watermark FindMinWatermark(scoped in ReadOnlySpan<long> data)
    {
        if (data.Length == 0)
            return Watermark.Nothing;

        // Completed slots hold the maximum sentinel, so the plain minimum over the whole span is the
        // minimum over the live sources.
        var min = data[0];
        
        for (var i = 1; i < data.Length; i++)
            min = Math.Min(min, data[i]);
        
        return Watermark.From(min);
    }
    
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ref long GetUnchecked(ref FastBuffer32 buffer, int index)
    {
        ref var first = ref Unsafe.As<FastBuffer32, long>(ref buffer);
        return ref Unsafe.Add(ref first, (nint)(uint)index);
    }
    
    [InlineArray(MaxSize)]
    private struct FastBuffer32
    {
        private long _element0;
    }
}
