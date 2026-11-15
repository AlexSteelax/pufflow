using System.Runtime.CompilerServices;
using Steelax.Pufflow.Operators.Common;
using static Steelax.Toolkit.HighPerformance.AdvanceBitOperations;

namespace Steelax.Pufflow.Operators.Internal;


internal struct WatermarkBarrier
{
    private const int MaxSize = 32;
    
    private readonly int _count;
    private WatermarkCollection _collection;
    
    // Bit flags of the watermarks set in the current round.
    private uint _round;
    // Bit flags of the completed sources.
    private uint _completed;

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
        
        _collection[..].Fill(Watermark.Nothing);
    }

    [PublicAPI]
    public void Set(int index, Watermark watermark)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(index, _count);
        ArgumentOutOfRangeException.ThrowIfEqual(_completed, uint.MaxValue);
        
        // A non-significant value is not counted toward the round (optimization).
        if (watermark.IsNothing)
            return;
        
        ref var current = ref _collection[index];

        Debug.Assert(watermark >= current, "Next watermark must be greater or equal of current.");
        
        // If the value didn't change (or is less, which is invalid), skip it for this round (optimization).
        if (watermark <= current)
            return;
        
        current = watermark;
        
        SetBit(ref _round, index);
    }

    [PublicAPI]
    public void Complete(int index)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(index, _count);
        ArgumentOutOfRangeException.ThrowIfEqual(_completed, uint.MaxValue);
        
        // Exit early if the completion flag is already set.
        if (!TrySetBit(ref _completed, index))
            return;

        // Adjust the current round; the round reset later accounts for this via the completed mask.
        SetBit(ref _round, index);
    }
    
    [PublicAPI]
    public bool IsCompleted => HasAllBits(_completed);
    
    [PublicAPI]
    public bool HasCompleted(int index) => IsBitSet(_completed, index);

    [PublicAPI]
    public bool NextRound(out Watermark watermark)
    {
        if (HasAllBits(_round))
        {
            // If all sources are completed, the minimum over incomplete ones is undefined; look for the
            // maximum instead. The maximum is computed only once, so its cost does not matter.
            if (HasAllBits(_completed))
            {
                // Reset the round.
                _round = 0;
                watermark = FindMaxWatermark(_collection[.._count]);
            }
            else
            {
                // Reset the round (only active sources are kept).
                _round = _completed;
                watermark = FindMinWatermark(_collection[.._count], ~_completed);
            }
            
            return true;
        }

        watermark = default;
        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static Watermark FindMaxWatermark(scoped in ReadOnlySpan<long> data)
    {
        if (data.Length == 0)
            return Watermark.Nothing;

        var max = data[0];
        
        for (var i = 1; i < data.Length; i++)
            max = Math.Max(max, data[i]);

        return Watermark.From(max);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)] // Inlines the code directly at the call site.
    private static Watermark FindMinWatermark(scoped in ReadOnlySpan<long> data, uint activeMask)
    {
        // If every element has been excluded (completed).
        if (!TryPopBit(ref activeMask, out var index))
            return Watermark.Nothing;

        var min = data[index];

        while (TryPopBit(ref activeMask, out index))
            min = Math.Min(min, data[index]);

        return Watermark.From(min);
    }
    
    [InlineArray(MaxSize)]
    private struct WatermarkCollection
    {
        private long _element0;
    }
}