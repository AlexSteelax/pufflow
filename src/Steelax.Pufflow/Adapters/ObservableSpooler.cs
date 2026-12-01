using System.Runtime.CompilerServices;
using Steelax.Pufflow.Abstractions;
using Steelax.Toolkit.HighPerformance.Primitives;

namespace Steelax.Pufflow.Adapters;

/// <summary>
///     An observable write-side spool: composes a <see cref="Spooler{T, TProducator, TBuffer}"/> over an
///     <see cref="ObservableWriter{T}"/> so the spool also exposes the readiness signal.
/// </summary>
/// <typeparam name="T">The value type flowing through the producator.</typeparam>
/// <typeparam name="TBuffer">The parking ring buffer (an <see cref="IRingBuffer{T}"/> implementation).</typeparam>
[PublicAPI]
public struct ObservableSpooler<T, TBuffer> : IReadyNotifier
    where TBuffer : IRingBuffer<T>
{
    private Spooler<T, ObservableWriter<T>, TBuffer> _spooler;

    /// <summary>Binds the spool to the producator through an observable writer.</summary>
    /// <param name="producator">The push target written through the spool.</param>
    /// <param name="buffer">The parking ring buffer that holds values rejected by the target.</param>
    internal ObservableSpooler(IAsyncProducator<T> producator, TBuffer buffer)
    {
        _spooler = new Spooler<T, ObservableWriter<T>, TBuffer>(new ObservableWriter<T>(producator), buffer);
    }

    /// <summary>Delivers a value into the target, or parks it when the target is full (false — retry).</summary>
    /// <param name="value">The value to write.</param>
    /// <returns><see langword="true"/> when the value was delivered or parked; otherwise, <see langword="false"/>.</returns>
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryWrite(T value) => _spooler.TryWrite(value);

    /// <summary>Pushes the parked values into the target as capacity allows (inspect <see cref="HasCapacity"/> after).</summary>
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Flush() => _spooler.Flush();

    /// <summary>Whether a value can be parked right now (the parking buffer has a free slot).</summary>
    [PublicAPI]
    public bool HasCapacity
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _spooler.HasCapacity;
    }

    /// <summary>
    /// 
    /// </summary>
    [PublicAPI]
    public int Count
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _spooler.Count;
    }

    /// <summary>Flushes parked values and completes the target (false — retry on the readiness signal).</summary>
    /// <param name="ex">The completion exception, or <see langword="null"/> for a normal completion.</param>
    /// <returns><see langword="true"/> when the sequence has completed; otherwise, <see langword="false"/>.</returns>
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryComplete(Exception? ex = null) => _spooler.TryComplete(ex);

    /// <summary>Subscribes a readiness callback (fires when capacity becomes available or the stream ends).</summary>
    /// <param name="action">The callback invoked on readiness.</param>
    /// <returns>A token that detaches the callback when disposed.</returns>
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public IDisposable OnReady(Action action) => _spooler.GetPinnableReference().OnReady(action);
}