using JetBrains.Annotations;
using Steelax.Toolkit.HighPerformance.Concurrency.Primitives;

namespace Steelax.Pufflow.Sdk.Test.Common;

/// <summary>
///     A periodic backpressure driver: raises a <see cref="CompleteSignal" /> on a fixed cadence while running,
///     intended as the <c>moveNext</c> gate of a <c>Sink</c>. The sink consumes exactly one item per signal, so
///     the downstream acceptance is throttled to one item per interval — the pipeline under test experiences
///     deterministic backpressure instead of flowing freely.
/// </summary>
/// <remarks>
///     <para>
///         The control is created paused and produces nothing until <see cref="Resume" />. <see cref="Pause" />
///         stops the signal without disposing anything, so a test can alternate phases ("let the pipeline flow",
///         "hold the output back") freely. The signal completes on teardown (<see cref="Dispose" /> /
///         <see cref="DisposeAsync" />), releasing any sink waiting on the gate — a paused control must never
///         leave the sink stuck at stream end.
///     </para>
///     <para>
///         All members are intended for single-threaded test usage; <see cref="IsRunning" /> is read from the
///         timer loop and is <see langword="volatile" /> accordingly.
///     </para>
/// </remarks>
[PublicAPI]
public sealed class Throttle(TimeSpan interval, CancellationToken cancellationToken) : IDisposable, IAsyncDisposable
{
    private readonly PeriodicTimer _timer = new(interval);
    private readonly CompleteSignal _signal = new();
    private readonly CancellationTokenSource _cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

    private volatile bool _running;
    private Task? _task;

    private bool _disposed;

    /// <summary>Pauses the signal: the cadence keeps ticking but no readiness is raised until <see cref="Resume" />.</summary>
    public void Pause()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        _running = false;
    }

    /// <summary>
    ///     Resumes the signal and starts the periodic loop on first use. After this, one readiness signal is
    ///     raised every <c>interval</c>, letting the gated sink accept one item per cadence.
    /// </summary>
    public void Resume()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        _running = true;
        _task ??= LoopAsync();
    }

    /// <summary>Indicates whether the periodic signal is currently being raised.</summary>
    public bool IsRunning => _running;

    private async Task LoopAsync()
    {
        try
        {
            while (!_cts.IsCancellationRequested)
            {
                if (!await _timer.WaitForNextTickAsync(_cts.Token))
                    break;

                if (_running)
                    _signal.Signal();
            }
        }
        catch (OperationCanceledException)
        {
            // The control is being torn down — nothing to do.
        }
        finally
        {
            _signal.Complete();
            _running = false;
        }
    }

    /// <summary>
    ///     Stops the control without waiting for the loop to unwind: cancels the token and releases the timer,
    ///     completing the signal so a gated sink is released.
    /// </summary>
    public void Dispose()
    {
        if (_disposed)
            return;

        _disposed = true;

        _cts.Cancel();
        _timer.Dispose();
        _cts.Dispose();
    }

    /// <summary>
    ///     Stops the control and waits for the periodic loop to finish, completing the signal so a gated sink is
    ///     released. Prefer over <see cref="Dispose" /> when the loop may be mid-tick.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
            return;

        _disposed = true;

        await _cts.CancelAsync();
        _timer.Dispose();

        if (_task is not null)
            await _task.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

        _cts.Dispose();
    }

    /// <summary>Exposes the underlying readiness signal so the control can be passed directly as a sink's <c>moveNext</c> gate.</summary>
    /// <param name="pbc">The control whose signal to expose.</param>
    /// <returns>The control's readiness signal.</returns>
    public static implicit operator CompleteSignal(Throttle pbc) => pbc._signal;
}
