using System.Runtime.CompilerServices;
using Microsoft.Extensions.ObjectPool;
using Steelax.Pufflow.Adapters;
using Steelax.Pufflow.Common;
using Steelax.Pufflow.Operators.Grouping;
using Steelax.Pufflow.Operators.Transforms;
using Steelax.Pufflow.Progress;
using Steelax.Toolkit.HighPerformance.Concurrency.Primitives;
using static Steelax.Toolkit.HighPerformance.AdvanceBitOperations;

namespace Steelax.Pufflow.Operators.Warming;

/// <summary>
///     [DRAFT] Warms the upstream stream in key batches (via <see cref="BatchDispatcher{TKey,TWarm,THasher}" />)
///     before forwarding values downstream.
/// </summary>
/// <typeparam name="TKey">The key type used to partition the stream for warming.</typeparam>
/// <typeparam name="TValue">The type of input values.</typeparam>
/// <typeparam name="TGroup">The type of warmed group results produced by an accumulator.</typeparam>
/// <typeparam name="TWarm">The warming data type produced by an <see cref="IAsyncJob{TKey,TWarm}" />.</typeparam>
/// <typeparam name="TKeySelector">The mapper from values to keys (struct).</typeparam>
/// <typeparam name="TAccumulator">
///     The per-key buffering instance: a weighted buffer drained into groups, resettable for reuse.
/// </typeparam>
/// <remarks>
///     <para>
///         A clean single-loop model built on <see cref="BatchDispatcher{TKey,TWarm,THasher}" /> and the
///         <see cref="WarmGate" />: the loop drains ready warmed results first (giving the delayed buffers output
///         priority), then reads the source and routes each value (accumulate / place-on-warm / passthrough).
///         The output is wrapped in an <see cref="ObservableSpooler{T,TBuffer}" />: a pure-pull item that the
///         downstream target rejects is parked in the spool, so the loop never loses a produced item to
///         backpressure — it simply stops extracting while the spool has no capacity.
///     </para>
    ///     <para>
    ///         Wake-up sources — source readiness, spool capacity, a completed warm job and the recurring linger
    ///         timer — raise signals through a shared <see cref="FanInSlim" />; the loop works whenever it wakes
    ///         and sleeps between passes, so no per-phase state machines are needed. Cancellation completes the
    ///         signal (<c>OnCancelled</c>), waking a sleeping loop, and the loop observes its token to exit.
    ///     </para>
///     <para>
///         Values of warmable keys are held back in their per-key buffer (the <see cref="WarmGate" />) until the
///         key's warming result is ready, then released in strict batch (head-of-line) order: the warmed
///         notification, then its groups, then the batch covering watermark. A key's entry stays in the gate
///         while its drain is in progress, so values appended meanwhile join the same live buffer.
///     </para>
/// </remarks>
[Flow]
internal sealed partial class BypassWarming<TKey, TValue, TGroup, TWarm, TKeySelector, TAccumulator> : IAsyncDisposable
    where TKeySelector : struct, IMapper<TValue, TKey>, IHashProvider<TKey>
    where TAccumulator : IWeightedBuffer<TValue, TGroup>, IResettable, new()
{
    #region signals

    /// <summary>The fan-in slot signaled when the source has data (or completes).</summary>
    private const int InputSlot = 0;

    /// <summary>The fan-in slot signaled when the spool frees capacity.</summary>
    private const int OutputSlot = 1;

    /// <summary>The fan-in slot signaled when a warm job completes.</summary>
    private const int WarmSlot = 2;

    /// <summary>The fan-in slot signaled by the recurring linger timer to flush a partial tail.</summary>
    private const int LingerSlot = 3;

    #endregion

    #region source and sink

    /// <summary>The observable peek/ack cursor over the upstream source.</summary>
    private ObservableCursor<Carrier<TValue>> _source;

    /// <summary>The write-side spool over the downstream output; parks rejected items so backpressure never loses one.</summary>
    private ObservableSpooler<Carrier<WarmOutput<TKey,TValue,TGroup,TWarm>>,CarrierSingleSlot<WarmOutput<TKey,TValue,TGroup,TWarm>>> _spool;


    #endregion

    #region state

    /// <summary>The shared fan-in multiplexing source readiness, spool capacity and warm completion.</summary>
    private readonly FanInSlim _signal;
    
    /// <summary>The delayed-warming buffer: per-key buffers, weight budget and the pull result surface.</summary>
    private WarmGate _gate;

    /// <summary>Recurring timer that periodically wakes the loop (through <see cref="LingerSlot" />) to flush a stalled partial tail.</summary>
    private readonly WatchTimer<FanInSlim> _linger;

    /// <summary>Selects the warming key for a value.</summary>
    private TKeySelector _keySelector;

    private uint _ready;

    #endregion

    /// <summary>Initializes a new instance of the <see cref="BypassWarming{TKey,TValue,TGroup,TWarm,TKeySelector,TAccumulator}" /> class.</summary>
    /// <param name="keySelector">Selects the warming key for each input value.</param>
    /// <param name="options">Tuning values for the warmer and the processor.</param>
    /// <param name="policy">Decides which keys require warming and receives the warm result.</param>
    /// <param name="jobFactory">Creates the warming jobs; owned by the dispatcher created here.</param>
    /// <param name="source">The upstream source consumed by the processor.</param>
    /// <param name="output">The downstream output producer.</param>
    /// <param name="context">The flow context hosting the background loop.</param>
    private BypassWarming(
        TKeySelector keySelector,
        WarmOptions options,
        IWarmPolicy<TKey> policy,
        IJobFactory<TKey, TWarm> jobFactory,
        IAsyncConsumator<Carrier<TValue>> source,
        IAsyncProducator<Carrier<WarmOutput<TKey, TValue, TGroup, TWarm>>> output,
        FlowContext context)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(jobFactory);
        ArgumentNullException.ThrowIfNull(policy);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.QueueWeightLimit);
        ArgumentOutOfRangeException.ThrowIfZero(options.SegmentTtl.TotalMilliseconds, nameof(options.SegmentTtl));

        _keySelector = keySelector;

        _source = Adapter.GetObservableCursor(source);
        _spool = Adapter.GetObservableSpooler(output);

        _signal = new FanInSlim();
        _ready = 0;
        
        var dispatcher = new BatchDispatcher<TKey, TWarm, TKeySelector>(
            batchCapacity: options.BatchCapacity,
            maxConcurrency: options.MaxConcurrency,
            maxQueued: options.MaxQueued,
            pooledJobsRatio: options.PooledJobsRatio,
            jobFactory);

        _gate = new WarmGate(
            dispatcher,
            policy,
            weightLimit: options.QueueWeightLimit,
            maxPooledEntries: options.MaxPooledEntries);

        // The recurring linger timer signals LingerSlot so the loop periodically flushes a stalled partial tail.
        _linger = new WatchTimer<FanInSlim>(static state => state.Signal(LingerSlot), _signal, options.SegmentTtl);

        // Wake the loop when a warm job completes.
        dispatcher.OnAnyReady += _signal.GetSignalCallback(WarmSlot).Handler;

        context.OnCancelled(_ => _signal.Complete());

        // Register the loop for release when the pipeline completes.
        context.RegisterBackgroundProcess(static (ctx, @this) => @this.LoopAsync(ctx), this);
        
        SetBit(ref _ready, InputSlot);
        SetBit(ref _ready, OutputSlot);
    }

    /// <summary>Releases the subscriptions, the linger timer and the dispatcher (which cancels its in-flight jobs).</summary>
    public async ValueTask DisposeAsync()
    {
        await _linger.DisposeAsync();
        await _gate.DisposeAsync();
    }

    /// <summary>
    ///     The consumer loop: drain ready warmed results into the spool, read the source, flush a stalled tail on
    ///     linger, and finish when the source completed and everything is drained.
    /// </summary>
    private async Task LoopAsync(CancellationToken cancellationToken)
    {
        // Wake the loop when the source produces a value (or completes) or the spool frees capacity.
        using var sourceToken = _source.OnReady(() => _signal.Signal(InputSlot));
        using var outputToken = _spool.OnReady(() => _signal.Signal(OutputSlot));
        
        try
        {
            // The recurring linger keeps the loop waking periodically so a stalled partial tail is flushed.
            _linger.Start();

            while (!cancellationToken.IsCancellationRequested)
            {
                // Drain ready results into the spool — the delayed buffers have output priority.
                DrainReady();

                // Read the source (peek/ack).
                ReadSource();
                
                // A linger fired — flush the stalled partial tail (idempotent).
                // The source ended — flush a partially filled tail so the remainder is emitted.
                if (TryUnsetBit(ref _ready, LingerSlot) || _source.IsCompleted)
                    _gate.ForceAssign();
                
                // Drain again after the forced flush.
                DrainReady();
                
                if (_signal.Take() is var ready && HasAnyBits(ready))
                {
                    _ready |= ready;
                    continue;
                }

                // 6. The source completed and everything is drained — finish. TryComplete flushes any parked
                //    items and returns false while the target is full (retried on the next capacity signal).
                if (_source.IsCompleted && !_gate.HasAnyEntry && _spool.TryComplete())
                {
                    _signal.Complete();
                    return;
                }

                // Stand by until a relevant signal wakes the loop.
                await _signal.WaitAsync();
            }
        }
        catch (Exception ex)
        {
            // A fault aborts the stream: the spool completes the output with the error, abandoning parked
            // items. The delivery is best-effort — a terminal target may reject the completion, and the
            // loop must still unwind cleanly.
            try
            {
                _spool.TryComplete(ex);
            }
            catch
            {
                // The output is already gone — there is nowhere to deliver the fault.
            }
        }
        finally
        {
            // Always complete the output producer — on normal completion, cancellation and exceptions alike.
            // Otherwise the external reader would hang, never receiving the end-of-stream signal.
            try
            {
                _spool.TryComplete();
            }
            catch
            {
                // A canceled/terminated target may refuse completion; the loop has already stopped.
            }
        }
    }

    /// <summary>
    ///     Extracts ready warmed results from the gate into the spool while the spool can accept them. A produced
    ///     item is never lost: extraction happens only when the spool has parking capacity, so a rejected target
    ///     write parks the item instead of dropping it.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void DrainReady()
    {
        _spool.Flush();

        if (!(IsBitSet(_ready, WarmSlot) && IsBitSet(_ready, OutputSlot)))
            return;

        while (true)
        {
            if (!_spool.HasCapacity)
            {
                UnsetBit(ref _ready, OutputSlot);
                return;
            }

            if (_gate.TryTakeResult(out var item))
            {
                _spool.TryWrite(item);
            }
            else
            {
                UnsetBit(ref _ready, WarmSlot);
                return;
            }
        }
    }

    /// <summary>
    ///     Advances the source, routing each value through the gate (accumulate / place-on-warm / passthrough)
    ///     and acknowledging it once fully handled.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void ReadSource()
    {
        _spool.Flush();
        
        if (!(IsBitSet(_ready, InputSlot) && IsBitSet(_ready, OutputSlot)))
            return;
        
        while (true)
        {
            if (!_spool.HasCapacity)
            {
                UnsetBit(ref _ready, OutputSlot);
                return;
            }

            if (_source.TryPeek(out var item))
            {
                var decision = item.HasValue
                    ? _gate.Append(_keySelector.Map(item.Value), in item)
                    : _gate.Append(item.Watermark);
                
                switch (decision)
                {
                    case WarmGate.Decision.Accumulated:
                        // The value is buffered or the bare watermark is held back — nothing to write.
                        _source.Ack();
                        break;

                    case WarmGate.Decision.Passthrough:
                        // The delayed queue is empty — forward the value (or bare watermark) unchanged.
                        EmitPassthrough(item);
                        _source.Ack();
                        break;

                    case WarmGate.Decision.ValueOnlyPassthrough:
                        // The delayed queue is non-empty — forward the value without its watermark (held back).
                        EmitPassthrough(item.OnlyValueOrEmpty());
                        _source.Ack();
                        break;

                    case WarmGate.Decision.Backpressure:
                        // The value cannot be accepted right now — retain it until a capacity/budget signal wakes us.
                        return;
                }
            }
            else
            {
                UnsetBit(ref _ready, InputSlot);
                return;
            }
        }
    }

    /// <summary>Emits a passthrough value (or bare watermark) into the spool; <see langword="false" /> when the spool has no capacity.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void EmitPassthrough(scoped in Carrier<TValue> item)
    {
        var output = item.HasValue
            ? new Carrier<WarmOutput<TKey, TValue, TGroup, TWarm>>(WarmOutput<TKey, TValue, TGroup, TWarm>.FromValue(item.Value), item.Watermark)
            : new Carrier<WarmOutput<TKey, TValue, TGroup, TWarm>>(item.Watermark);

        _spool.TryWrite(output);
    }
}
