using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using Steelax.Pufflow.Abstractions;

namespace Steelax.Pufflow.Adapters;

/// <summary>
///     An observable peek/ack cursor: composes an <see cref="Cursor{T,TConsumator}"/> over an
///     <see cref="ObservableReader{T}"/> so the cursor also exposes the readiness signal.
/// </summary>
/// <typeparam name="T">The value type flowing through the consumator.</typeparam>
[PublicAPI]
public struct ObservableCursor<T> : IReadyNotifier
{
    private Cursor<T, ObservableReader<T>> _cursor;
    
    /// <summary>Binds the cursor to the consumator through an observable reader.</summary>
    /// <param name="consumator">The pull consumator read through the cursor.</param>
    [PublicAPI]
    internal ObservableCursor(IAsyncConsumator<T> consumator)
    {
        _cursor = new Cursor<T, ObservableReader<T>>(new ObservableReader<T>(consumator));
    }
    
    /// <summary>Peeks the current value (held item, or the next one read from the consumator).</summary>
    /// <param name="value">The current value, when available.</param>
    /// <returns><see langword="true"/> when a value is available; otherwise, <see langword="false"/>.</returns>
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryPeek([MaybeNullWhen(false)] out T value) => _cursor.TryPeek(out value);
    
    /// <summary>Acknowledges the current value, advancing the cursor to the next source item.</summary>
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Ack() => _cursor.Ack();
    
    /// <summary>Indicates whether the underlying consumator has ended and no value is pending.</summary>
    [PublicAPI]
    public readonly bool IsCompleted
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _cursor.IsCompleted;
    }

    /// <summary>Subscribes a readiness callback (fires when data becomes available or the stream ends).</summary>
    /// <param name="action">The callback invoked on readiness.</param>
    /// <returns>A token that detaches the callback when disposed.</returns>
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public IDisposable OnReady(Action action) => _cursor.GetPinnableReference().OnReady(action);
}