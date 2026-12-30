using Confluent.Kafka;
using Steelax.Pufflow.Progress;
using Steelax.Toolkit.HighPerformance.Primitives;

namespace Steelax.Pufflow.Operators.Kafka;

[PublicAPI]
internal struct WatermarkOffsetTracker(int capacity)
{
    /// <summary>The pool of progress windows (pre-allocated windows, reused without allocations).</summary>
    private readonly RingCursor<WatermarkOffsetCollection> _windows = new(capacity, static () => new WatermarkOffsetCollection());
    
    /// <summary>
    ///     Returns the last (active) window; if no window exists yet, creates the first one and returns it.
    /// </summary>
    /// <returns>A reference to the last window in the pool.</returns>
    public ref WatermarkOffsetCollection TakeWindow(out bool newWindow)
    {
        if (_windows.PeekLast(out var lastIndex))
        {
            newWindow = false;
            return ref _windows[lastIndex];
        }

        // No windows yet — reserve the first slot (the window is pre-created by the RingCursor factory).
        if (!_windows.AdvanceLast(out var newIndex))
            Debug.Fail("Failed to reserve the first window slot.");

        newWindow = true;
        return ref _windows[newIndex];
    }
    
    /// <summary>
    ///     Attempts to open a new window right after the current one. On success, increments the closed-window
    ///     counter (the previous window is considered closed). If the pool is full, does nothing.
    /// </summary>
    /// <remarks>
    ///     Called when the current (tail) window is closed per <see cref="KafkaSourceOptions.WindowLifetime" />
    ///     and the next one needs to be started. If no free slot is available, new data keeps being written
    ///     into the last window (consolidation).
    /// </remarks>
    public bool NextWindow()
    {
        if (_windows.PeekLast(out var lastIndex) && _windows[lastIndex].IsEmpty)
            return false;
        
        return _windows.AdvanceLast(out _);
    }

    /// <summary>
    ///     Stores the offsets of all leading windows whose watermark does not exceed the confirmed progress.
    /// </summary>
    /// <typeparam name="TKey">The Kafka message key type.</typeparam>
    /// <typeparam name="TValue">The Kafka message value type.</typeparam>
    /// <param name="watermark">The confirmed progress watermark.</param>
    /// <param name="consumer">The consumer to store offsets through.</param>
    public void WriteTo<TKey, TValue>(Watermark watermark, IConsumer<TKey, TValue> consumer)
    {
        while (_windows.PeekFirst(out var index))
        {
            ref var woc = ref _windows[index];

            if (watermark < woc.Watermark)
                return;
            
            foreach (var tpe in woc)
                consumer.StoreOffset(new TopicPartitionOffset(tpe.Key.Topic, tpe.Key.Partition, tpe.Value, tpe.Key.LeaderEpoch));
            
            woc.Clear();
            _windows.ShrinkFirst();
        }
    }
}