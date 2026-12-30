using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using JinShil.MixinSourceGenerator;
using Steelax.Pufflow.Progress;
using Steelax.Toolkit.HighPerformance.Primitives;

namespace Steelax.Pufflow.Adapters;

file struct CarrierBufferCore<TElement, TBuffer>() : IRingBuffer<Carrier<TElement>>
    where TBuffer : struct, IRingBuffer<Carrier<TElement>>
{
    [MixinIgnore] private TBuffer _buffer = new();
    
    /// <inheritdoc/>
    [UnscopedRef, MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ref Carrier<TElement> Peek() => ref _buffer.Peek();

    /// <inheritdoc/>
    [UnscopedRef, MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ref Carrier<TElement> PeekLast() => ref _buffer.PeekLast();

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryEnqueue(Carrier<TElement> item)
    {
        if (_buffer.Count == 0)
            return _buffer.TryEnqueue(item);
        
        // alternative path
        
        ref var last = ref _buffer.PeekLast();
            
        // Instead of enqueuing a new element, fold the incoming watermark into the trailing element.
        if (item is { HasValue: false })
        {
            last = last.WithWatermark(item.Watermark.Max(last.Watermark));
            return true;
        }
            
        // If the trailing element is a bare progress marker, fold its watermark into the incoming element.
        if (last is { HasValue: false })
        {
            last = item.WithWatermark(item.Watermark.Max(last.Watermark));
            return true;
        }

        return _buffer.TryEnqueue(item);
    }
    
    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void EnqueueOverwrite(Carrier<TElement> item) => _buffer.EnqueueOverwrite(item);
    
    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryDequeue(out Carrier<TElement> item) => _buffer.TryDequeue(out item);
    
    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Clear() => _buffer.Clear();

    /// <inheritdoc/>
    public int Capacity
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _buffer.Capacity;
    }

    /// <inheritdoc/>
    public int Count
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _buffer.Count;
    }

    /// <inheritdoc/>
    public bool IsEmpty
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _buffer.IsEmpty;
    }

    /// <inheritdoc/>
    public ref Carrier<TElement> this[int index]
    {
        [UnscopedRef, MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => ref _buffer[index];
    }
}

/// <summary>
///     A fixed-capacity ring buffer over <see cref="Carrier{TElement}"/> that folds watermark-only
///     envelopes into the trailing element instead of growing the buffer.
/// </summary>
/// <typeparam name="TElement">The element type carried by the envelopes.</typeparam>
/// <param name="capacity">The number of envelopes the buffer can hold.</param>
[PublicAPI, Mixin(typeof(CarrierBufferCore<,>))]
public partial struct CarrierRingBuffer<TElement>(int capacity) : IRingBuffer<Carrier<TElement>>
{
    private RingBuffer<Carrier<TElement>> _buffer = new(capacity);
}

/// <summary>
///     A single-slot buffer over <see cref="Carrier{TElement}"/> that folds watermark-only
///     envelopes into the stored element.
/// </summary>
/// <typeparam name="TElement">The element type carried by the envelopes.</typeparam>
[PublicAPI, Mixin(typeof(CarrierBufferCore<,>))]
public partial struct CarrierSingleSlot<TElement>() : IRingBuffer<Carrier<TElement>>
{
    private SingleSlot<Carrier<TElement>> _buffer = new();
}