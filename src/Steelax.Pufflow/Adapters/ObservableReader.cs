using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using Steelax.Pufflow.Abstractions;
using Steelax.Toolkit.HighPerformance;
using Steelax.Toolkit.HighPerformance.Concurrency.Primitives;

namespace Steelax.Pufflow.Adapters;

/// <summary>
///     An observable wrapper over an asynchronous pull consumator: <see cref="TryRead"/> retries non-blocking
///     once readiness is signalled, and readiness is exposed through <see cref="OnReady"/> (bridging an
///     <typeparamref name="T"/> consumator or the underlying <c>WaitToReadAsync</c> into an edge-triggered signal).
/// </summary>
/// <typeparam name="T">The value type flowing through the consumator.</typeparam>
[PublicAPI]
public struct ObservableReader<T> : IConsumator<T>, IReadyNotifier
    where T : allows ref struct
{
    private readonly IAsyncConsumator<T> _consumator;
    private readonly EventTask<bool>? _eventer;

    /// <summary>Wraps the consumator; an internal event bridge is created when it is not a ready notifier.</summary>
    /// <param name="consumator">The pull consumator wrapped by the reader.</param>
    [PublicAPI]
    internal ObservableReader(IAsyncConsumator<T> consumator)
    {
        _consumator = consumator;
        _eventer = consumator is IReadyNotifier { CanNotify: true } ? null : new EventTask<bool>();
    }

    /// <summary>
    ///     Attempts to read a value without blocking. When nothing is ready, observes the readiness signal and
    ///     retries once it fires synchronously; otherwise returns <see langword="false"/> with the signal armed.
    /// </summary>
    /// <param name="item">The read value, when available.</param>
    /// <returns><see langword="true"/> when a value was read; otherwise, <see langword="false"/>.</returns>
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public readonly bool TryRead([MaybeNullWhen(false)] out T item)
    {
        CheckAgain:
        
        if (_consumator.TryRead(out item))
            return true;

        if (_eventer is null)
            return false;
        
        var state = _eventer.GetState();

        if (state.IsPending)
            return false;

        if (state.IsCompleted)
        {
            if (!_eventer.GetResult())
                return false;
        }

        if (!_eventer.Observe(_consumator.WaitToReadAsync(), OnCompletedBehavior.SkipCallbackIfCompleted))
            return false;
        
        if (_eventer.GetResult())
            goto CheckAgain;

        return false;
    }

    /// <summary>Indicates whether the underlying consumator has ended.</summary>
    [PublicAPI]
    public readonly bool IsCompleted
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _consumator.IsCompleted;
    }
    
    /// <summary>Subscribes a readiness callback (fires when data becomes available or the stream ends).</summary>
    /// <param name="action">The callback invoked on readiness.</param>
    /// <returns>
    ///     A token that detaches the callback when disposed; for a ready notifier consumator the underlying
    ///     token is passed through, otherwise a bridge token over the internal signal.
    /// </returns>
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public readonly IDisposable OnReady(Action action)
    {
        if (_eventer is not null)
        {
            var eventer = _eventer;
            return Common.ReadyNotifierToken
                .OnEvent(() => eventer.OnReady += action)
                .OnDispose(() => eventer.OnReady -= action)
                .Create(eventer);
        }
        
        if (_consumator is IReadyNotifier { CanNotify: true } notifier)
            return notifier.OnReady(action);
        
        throw new NotSupportedException();
    }
}