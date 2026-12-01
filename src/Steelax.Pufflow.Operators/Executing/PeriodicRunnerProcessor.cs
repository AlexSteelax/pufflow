// using Steelax.Pufflow.Adapters;
// using Steelax.Pufflow.Common;
// using Steelax.Pufflow.Progress;
// using Steelax.Toolkit.HighPerformance;
// using Steelax.Toolkit.HighPerformance.Concurrency.Primitives;
//
// namespace Steelax.Pufflow.Operators.Executing;
//
// [Flow]
// internal sealed partial class PeriodicRunnerProcessor<T> : IAsyncConsumator<Carrier<T>>, IDisposable, IAsyncDisposable
// {
//     private const int SourceReadyLabel = 0;
//     private const int IntervalCompleteLabel = 1;
//
//     private readonly Action _handler;
//     private readonly WatchTimer<FanInSlim> _runnerTimer;
//     private readonly FanInSlim _fanInSlim;
//     
//     private ObservableCursor<Carrier<T>> _cursor;
//     private IDisposable? _readyToken;
//
//     private Watermark _lastWatermark = Watermark.Nothing;
//
//     public PeriodicRunnerProcessor(Action handler, TimeSpan period, TimeProvider? timeProvider,
//         IAsyncConsumator<Carrier<T>> source, out IAsyncConsumator<Carrier<T>> target, FlowContext context)
//     {
//         _handler = handler;
//         _fanInSlim = new FanInSlim();
//         _runnerTimer = new WatchTimer<FanInSlim>(static fanInSlim => fanInSlim.Signal(IntervalCompleteLabel), _fanInSlim, period, timeProvider);
//
//         _cursor = Adapter.GetObservableCursor(source);
//         target = this;
//         context.OnCancelled(_ => _fanInSlim.Complete());
//
//         _readyToken = _cursor.OnReady(_fanInSlim.GetSignalCallback(SourceReadyLabel).Handler);
//
//         // The recurrence kickoff: the timer is created stopped and must be started once the processor is
//         // wired into a live pipeline.
//         _runnerTimer.Start();
//     }
//
//     private bool HandleExecute(out Carrier<T> carrier)
//     {
//         // Invoke the handler.
//         _handler.Invoke();
//
//         // If a watermark settled from a previous stage, hand it through.
//         // Because the watermark is carried separately from data, this provides a natural heartbeat.
//         if (!_lastWatermark.IsNothing)
//         {
//             carrier = new Carrier<T>(_lastWatermark);
//             _lastWatermark = Watermark.Nothing;
//             return true;
//         }
//
//         carrier = default;
//         return false;
//     }
//
//     private bool TrySourceRead(out Carrier<T> value)
//     {
//         // A phantom Carrier (no value, no watermark) is pointless to forward: it does not drive progress.
//         while (_cursor.TryPeek(out var carrier))
//         {
//             Debug.Assert(carrier.Watermark >= _lastWatermark);
//             
//             _cursor.Ack();
//             
//             if (carrier.HasWatermark)
//                 _lastWatermark = carrier.Watermark;
//
//             if (carrier.HasValue)
//             {
//                 value = new Carrier<T>(carrier.Value, Watermark.Nothing);
//                 return true;
//             }
//         }
//         
//         value = default;
//         return false;
//     }
//
//     public bool TryRead(out Carrier<T> value)
//     {
//         var state = _fanInSlim.Take();
//
//         if (_fanInSlim.IsCompleted)
//         {
//             value = default;
//             return false;
//         }
//         
//         // Check whether the timer fired.
//         if (AdvanceBitOperations.IsBitSet(state, IntervalCompleteLabel) && HandleExecute(out value))
//             return true;
//         
//         if (TrySourceRead(out value))
//             return true;
//
//         if (_cursor.IsCompleted)
//         {
//             _fanInSlim.Complete();
//
//             // The final read surfaces a completion fault: a source fault must not be lost when it
//             // lands in the window between the drain loop exit and this flag check.
//             if (_cursor.TryPeek(out _))
//                 _cursor.Ack();
//
//             // Finalize with the handler.
//             if (HandleExecute(out value))
//                 return true;
//         }
//         
//         value = default;
//         return false;
//     }
//
//     public bool IsCompleted => _fanInSlim.IsCompleted;
//     
//     public ValueTask<bool> WaitToReadAsync()
//     {
//         var state = _fanInSlim.Peek();
//
//         return AdvanceBitOperations.HasAnyBits(state)
//             ? ValueTask.FromResult(true)
//             : _fanInSlim.WaitAsync();
//     }
//
//     public void Dispose()
//     {
//         _readyToken?.Dispose();
//         _runnerTimer.Dispose();
//     }
//
//     public async ValueTask DisposeAsync()
//     {
//         _readyToken?.Dispose();
//         await _runnerTimer.DisposeAsync();
//     }
// }