using System.Runtime.CompilerServices;
using JinShil.MixinSourceGenerator;
using Steelax.Pufflow.Adapters;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Transforms;

internal static partial class BypassManyMapper<TIn, TOut, TMapper>
{
    /// <summary>
    /// 
    /// </summary>
    [Flow]
    public sealed partial class ProducatorCarrier: IProducator<Carrier<TIn>>, IReadyNotifier
    {
        private Cursor<TOut, TMapper> _mapper;
        private Watermark _watermark;
        [MixinIgnore] private Spooler<Carrier<TOut>, CarrierSingleSlot<TOut>> _output;

        private ProducatorCarrier(TMapper mapper, out IProducator<Carrier<TIn>> input, IProducator<Carrier<TOut>> output)
        {
            _mapper = Adapter.GetCursor<TOut, TMapper>(mapper);
            _output = Adapter.GetSpooler(output);
            
            input = this;
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryWrite(Carrier<TIn> item)
        {
            _output.Flush();
            
            if (!_output.HasCapacity)
                return false;
            
            // Once the incoming item is loaded into the iteration it is considered accepted: the producer moves
            // on to the next value without retrying this one (the iteration tail stays held in the cursor and is
            // drained by the following TryWrite or by TryComplete). A reject before the item is loaded signals
            // backpressure on the incoming value itself.
            var currentLoaded = false;
            
            while (true)
            {
                // Drain the loaded iteration into the spool; the peek is held on backpressure, so nothing is lost.
                if (_mapper.TryPeek(out var targetItem))
                {
                    if (_watermark.IsNothing)
                    {
                        if (!_output.TryWrite(targetItem))
                            return currentLoaded;
                    }
                    else
                    {
                        if (!_output.TryWrite(new Carrier<TOut>(targetItem, _watermark)))
                            return currentLoaded;
                        
                        _watermark = default;
                    }
                    
                    _mapper.Ack();
                    continue;
                }
                
                if (!_watermark.IsNothing)
                {
                    if (!_output.TryWrite(new Carrier<TOut>(_watermark)))
                        return currentLoaded;

                    _watermark = default;
                }
                
                // The iteration is exhausted: load the incoming item (only once per item).
                if (!currentLoaded)
                {
                    if (item.Watermark > _watermark)
                        _watermark = item.Watermark;
                    
                    if (item.HasValue)
                        _mapper.GetPinnableReference().Reset(item.Value);
                    
                    currentLoaded = true;
                    continue;
                }
                
                // The item was loaded and fully drained — accept the next one.
                return true;
            }
        }
        
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryComplete(Exception? ex = null)
        {
            // Fault path: the reader may be dead, so the held tail is abandoned rather than drained — completion
            // must not stall on backpressure while the stream is already going down.
            if (ex is not null)
                return _output.TryComplete(ex);

            try
            {
                // Graceful path: the producer may have advanced without fully draining the last iteration —
                // flush the held tail before completing the output, so nothing is lost on the completion path.
                while (_mapper.TryPeek(out var targetItem))
                {
                    if (_watermark.IsNothing)
                    {
                        if (!_output.TryWrite(targetItem))
                            return false;
                    }
                    else
                    {
                        if (!_output.TryWrite(new Carrier<TOut>(targetItem, _watermark)))
                            return false;
                        
                        _watermark = default;
                    }

                    _mapper.Ack();
                }
            }
            catch (Exception ex2)
            {
                // A throw from the tail flush fails the stream: complete with that error instead of losing it.
                ex = ex2;
            }
            
            return _output.TryComplete(ex);
        }
        
        /// <inheritdoc/>
        public bool CanNotify => _output.GetPinnableReference() is IReadyNotifier;
        
        /// <inheritdoc/>
        public IDisposable OnReady(Action action)
        {
            if (_output.GetPinnableReference() is IReadyNotifier notifier)
                return notifier.OnReady(action);
        
            throw new NotSupportedException();
        }
    }
    
    /// <inheritdoc cref="ProducatorCarrier"/>
    [Flow]
    [Mixin(typeof(BypassManyMapper<,,>.ProducatorCarrier))]
    public sealed partial class AsyncProducatorCarrier: IAsyncProducator<Carrier<TIn>>, IReadyNotifier
    {
        private AsyncSpooler<Carrier<TOut>,CarrierSingleSlot<TOut>> _output;
        
        private AsyncProducatorCarrier(TMapper mapper, out IAsyncProducator<Carrier<TIn>> input, IAsyncProducator<Carrier<TOut>> output)
        {
            _mapper = Adapter.GetCursor<TOut, TMapper>(mapper);
            _output = Adapter.GetAsyncSpooler(output);

            input = this;
        }
    
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask<bool> WaitToWriteAsync() => _output.WaitToWriteAsync();
    }
}