using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using Steelax.Pufflow.Adapters;
using Steelax.Pufflow.Operators.Progress;
using Steelax.Pufflow.Progress;
using Steelax.Toolkit.HighPerformance.Concurrency.Primitives;
using static Steelax.Toolkit.HighPerformance.AdvanceBitOperations;

namespace Steelax.Pufflow.Operators.Merging;

[Flow]
internal sealed partial class BypassMerging<T> : IAsyncConsumator<Carrier<T>>, IDisposable
{
    private readonly FanInSlim _fanIn;
    private readonly ObservableReader<Carrier<T>>[] _cursors;
    private readonly Stack<IDisposable> _readyTokens;
    
    private WatermarkBarrier _barrier;
    private uint _ready;
    private uint _offset;

    private ExceptionDispatchInfo? _ex;
    
    private BypassMerging([Configurable] IAsyncConsumator<Carrier<T>>[] sources, out IAsyncConsumator<Carrier<T>> target, FlowContext context)
    {
        // Only up to 32 sources are supported for merging — more than enough in practice.
        ArgumentOutOfRangeException.ThrowIfGreaterThan(sources.Length, 32, nameof(sources));

        _fanIn = new FanInSlim();
        _cursors = new ObservableReader<Carrier<T>>[sources.Length];
        _readyTokens = new Stack<IDisposable>(sources.Length);
        
        _barrier = new WatermarkBarrier(sources.Length);
        
        // Seed all readiness bits to 1 so the first wait-for-values cycle runs without extra logic.
        _ready = OfFirstBits(sources.Length);
        
        for (var i = 0; i < sources.Length; i++)
        {
            _cursors[i] = Adapter.GetObservableReader(sources[i]);
            _readyTokens.Push(_cursors[i].OnReady(_fanIn.GetSignalCallback(i).Handler));
        }

        target = this;
        context.OnCancelled(_ => _fanIn.Complete());
    }
    
    public bool TryRead(out Carrier<T> item)
    {
        if (_fanIn.IsCompleted)
        {
            _ex?.Throw();
            
            item = default;
            return false;
        }
        
        Repeat:
        
        // Poll the ready sources, round-robin across them.
        while (TryPopBit(ref _ready, out var index, _offset))
        {
            ref var reader = ref _cursors[index];

            if (!reader.TryRead(out var originalItem))
            {
                if (_barrier.HasCompleted(index))
                    continue;
                
                if (!reader.IsCompleted)
                    continue;
                
                // The final read surfaces a completion fault: a source fault must not be lost when it
                // lands in the window between the drain loop exit and this flag check.
                try
                {
                    reader.TryRead(out _);
                }
                catch(Exception ex)
                {
                    _ex = ExceptionDispatchInfo.Capture(ex);
                    _ready = 0;
                    _fanIn.Complete();
                    throw;
                }
                finally
                {
                    _barrier.Complete(index);
                }

                // A completed source may close the current round: emit the round watermark as a bare
                // carrier (the terminal marker once every source has completed). Nothing rounds emit nothing.
                if (!_barrier.NextRound(out var round))
                    continue;

                if (round.IsNothing)
                    continue;
                
                item = new Carrier<T>(round);
                return true;
            }
            
            _barrier.Set(index, originalItem.Watermark);
            SetBit(ref _ready, index);

            var watermark = _barrier.NextRound();

            if (watermark.IsNothing && !originalItem.HasValue)
                continue;
            
            // Advance the offset so readiness is drained from the next source — prevents an
            // always-ready source from monopolizing every call.
            _offset++;
            
            item = originalItem.WithWatermark(watermark);
            return true;
        }

        if (_barrier.IsCompleted)
        {
            _fanIn.Complete();
            item = default;
            return false;
        }
        
        _ready |= _fanIn.Take();

        if (HasAnyBits(_ready))
            goto Repeat;
        
        item = default;
        return false;
    }

    public bool IsCompleted
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _fanIn.IsCompleted;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ValueTask<bool> WaitToReadAsync()
    {
        return HasAnyBits(_ready) ? ValueTask.FromResult(true) : _fanIn.WaitAsync();
    }

    public void Dispose()
    {
        while(_readyTokens.TryPop(out var disposable))
            disposable.Dispose();
    }
}