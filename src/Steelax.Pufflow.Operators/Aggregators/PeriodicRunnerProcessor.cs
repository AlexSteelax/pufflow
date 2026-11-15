using Steelax.Pufflow.Operators.Common;
using Steelax.Pufflow.Operators.Internal;
using Steelax.Toolkit.HighPerformance;
using Steelax.Toolkit.HighPerformance.Concurrency.Primitives;

namespace Steelax.Pufflow.Operators.Aggregators;

[Flow]
internal sealed partial class PeriodicRunnerProcessor<T> : IAsyncConsumator<Carrier<T>>, IDisposable, IAsyncDisposable
{
    private const int SourceReadyLabel = 0;
    private const int IntervalCompleteLabel = 1;

    private readonly Action _handler;
    private readonly WatchTimer<FanInSlim> _runnerTimer;
    private readonly FanInSlim _fanInSlim;
    
    private ManualConsumator<Carrier<T>> _source = null!;

    private Watermark _lastWatermark = Watermark.Nothing;

    public PeriodicRunnerProcessor(Action handler, TimeSpan period, TimeProvider? timeProvider,
        IAsyncConsumator<Carrier<T>> source, out IAsyncConsumator<Carrier<T>> target, FlowContext context)
    {
        _handler = handler;
        _fanInSlim = new FanInSlim();
        _runnerTimer = new WatchTimer<FanInSlim>(static fanInSlim => fanInSlim.Signal(IntervalCompleteLabel), _fanInSlim, period, timeProvider);

        _source = ManualConsumator<Carrier<T>>.Create(source);
        target = this;
        context.OnCancelled(_ => _fanInSlim.Complete());

        _source.OnReady += _fanInSlim.GetSignalCallback(SourceReadyLabel).Handler;

        // The recurrence kickoff: the timer is created stopped and must be started once the processor is
        // wired into a live pipeline.
        _runnerTimer.Start();
    }

    private bool HandleExecute(out Carrier<T> carrier)
    {
        // Invoke the handler.
        _handler.Invoke();

        // If a watermark settled from a previous stage, hand it through.
        // Because the watermark is carried separately from data, this provides a natural heartbeat.
        if (!_lastWatermark.IsNothing)
        {
            carrier = new Carrier<T>(_lastWatermark);
            _lastWatermark = Watermark.Nothing;
            return true;
        }

        carrier = default;
        return false;
    }

    private bool TrySourceRead(out Carrier<T> value)
    {
        // A phantom Carrier (no value, no watermark) is pointless to forward: it does not drive progress.
        while (_source.TryGet(out var carrier))
        {
            Debug.Assert(carrier.Watermark >= _lastWatermark);
            
            _source.Ack();
            
            if (carrier.HasWatermark)
                _lastWatermark = carrier.Watermark;

            if (carrier.HasValue)
            {
                value = new Carrier<T>(carrier.Value, Watermark.Nothing);
                return true;
            }
        }
        
        value = default;
        return false;
    }

    public bool TryRead(out Carrier<T> value)
    {
        var state = _fanInSlim.Take();

        if (_fanInSlim.IsCompleted)
        {
            value = default;
            return false;
        }
        
        // Check whether the timer fired.
        if (AdvanceBitOperations.IsBitSet(state, IntervalCompleteLabel) && HandleExecute(out value))
            return true;
        
        if (TrySourceRead(out value))
            return true;

        if (_source.IsCompleted)
        {
            _fanInSlim.Complete();
            
            // Finalize with the handler.
            if (HandleExecute(out value))
                return true;
        }
        
        value = default;
        return false;
    }

    public bool IsCompleted => _fanInSlim.IsCompleted;
    
    public ValueTask<bool> WaitToReadAsync()
    {
        var state = _fanInSlim.Peek();

        return AdvanceBitOperations.HasAnyBits(state)
            ? ValueTask.FromResult(true)
            : _fanInSlim.WaitAsync();
    }

    public void Dispose()
    {
        _runnerTimer.Dispose();
    }

    public async ValueTask DisposeAsync()
    {
        await _runnerTimer.DisposeAsync();
    }
}