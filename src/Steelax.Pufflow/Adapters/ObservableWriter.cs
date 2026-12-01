using System.Runtime.CompilerServices;
using Steelax.Pufflow.Abstractions;
using Steelax.Toolkit.HighPerformance;
using Steelax.Toolkit.HighPerformance.Concurrency.Primitives;

namespace Steelax.Pufflow.Adapters;

/// <summary>
///     An observable wrapper over an asynchronous push producator: <see cref="TryWrite"/> retries non-blocking
///     once capacity is signalled, and readiness is exposed through <see cref="OnReady"/> (bridging an
///     <see cref="IReadyNotifier"/> producator or the underlying <c>WaitToWriteAsync</c> into an edge-triggered signal).
/// </summary>
/// <typeparam name="T">The value type flowing through the producator.</typeparam>
[PublicAPI]
public readonly struct ObservableWriter<T> : IProducator<T>, IReadyNotifier
    where T : allows ref struct
{
    private readonly IAsyncProducator<T> _producator;
    private readonly EventTask<bool>? _eventer;

    /// <summary>Wraps the producator; an internal event bridge is created when it is not a ready notifier.</summary>
    /// <param name="producator">The push producator wrapped by the writer.</param>
    internal ObservableWriter(IAsyncProducator<T> producator)
    {
        _producator = producator;
        _eventer = producator is IReadyNotifier { CanNotify: true } ? null : new EventTask<bool>();
    }

    /// <summary>
    ///     Attempts to write a value without blocking. When the target rejects, observes the readiness signal
    ///     and retries once capacity fires synchronously; otherwise returns <see langword="false"/> with the
    ///     signal armed.
    /// </summary>
    /// <param name="item">The value to write.</param>
    /// <returns><see langword="true"/> when the value was accepted; otherwise, <see langword="false"/>.</returns>
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryWrite(T item)
    {
        CheckAgain:
        
        if (_producator.TryWrite(item))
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

        if (!_eventer.Observe(_producator.WaitToWriteAsync(), OnCompletedBehavior.SkipCallbackIfCompleted))
            return false;
            
        if (_eventer.GetResult())
            goto CheckAgain;

        return false;
    }

    /// <summary>Completes (or faults) the underlying producator.</summary>
    /// <param name="ex">The completion exception, or <see langword="null"/> for a normal completion.</param>
    /// <returns><see langword="true"/> when the producator was completed by this call.</returns>
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryComplete(Exception? ex = null) => _producator.TryComplete(ex);

    /// <summary>Subscribes a readiness callback (fires when capacity becomes available or the stream ends).</summary>
    /// <param name="action">The callback invoked on readiness.</param>
    /// <returns>
    ///     A token that detaches the callback when disposed; for a ready notifier producator the underlying
    ///     token is passed through, otherwise a bridge token over the internal signal.
    /// </returns>
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public IDisposable OnReady(Action action)
    {
        if (_eventer is not null)
        {
            var eventer = _eventer;
            return Common.ReadyNotifierToken
                .OnEvent(() => eventer.OnReady += action)
                .OnDispose(() => eventer.OnReady -= action)
                .Create(eventer);
        }
        
        if (_producator is IReadyNotifier { CanNotify: true } notifier)
            return notifier.OnReady(action);
        
        throw new NotSupportedException();
    }
}