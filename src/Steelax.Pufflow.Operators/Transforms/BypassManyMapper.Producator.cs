using System.Runtime.CompilerServices;
using JinShil.MixinSourceGenerator;
using Steelax.Pufflow.Adapters;
using Steelax.Toolkit.HighPerformance.Primitives;

namespace Steelax.Pufflow.Operators.Transforms;

internal static partial class BypassManyMapper<TIn, TOut, TMapper>
{
    /// <summary>
    ///
    /// </summary>
    [Flow]
    public sealed partial class Producator: IProducator<TIn>, IReadyNotifier
    {
        private Cursor<TOut, TMapper> _mapper;
        [MixinIgnore] private Spooler<TOut, SingleSlot<TOut>> _output;
        
        private Producator(TMapper mapper, out IProducator<TIn> input, IProducator<TOut> output)
        {
            _mapper = Adapter.GetCursor<TOut, TMapper>(mapper);
            _output = Adapter.GetSpooler(output);
            
            input = this;
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryWrite(TIn item)
        {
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
                    if (!_output.TryWrite(targetItem))
                        return currentLoaded;
                    
                    _mapper.Ack();
                    continue;
                }
                
                // The iteration is exhausted: load the incoming item (only once per item).
                if (!currentLoaded)
                {
                    _mapper.GetPinnableReference().Reset(item);
                    currentLoaded = true;
                    continue;
                }
                
                // The item was loaded and fully drained — accept the next one.
                return true;
            }
        }

        /// <summary>
        ///     Completes the output. On a graceful completion (<paramref name="ex"/> is <see langword="null"/>) any
        ///     held iteration tail is drained first — the producer may have advanced without fully flushing the last
        ///     expansion, so the tail is pushed before the sequence ends. On a fault (<paramref name="ex"/> is not
        ///     <see langword="null"/>) the held tail is abandoned and the output is completed with the error
        ///     immediately: draining on a fault path would stall on backpressure from a reader that is already
        ///     going down. A throw from the graceful drain is folded into the completion error.
        /// </summary>
        /// <param name="ex">The completion exception, or <see langword="null"/> for a normal completion.</param>
        /// <returns>
        ///     <see langword="true"/> when the output has completed; <see langword="false"/> when it must be
        ///     retried after capacity becomes available (graceful completion only — the fault path never retries).
        /// </returns>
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
                    if (!_output.TryWrite(targetItem))
                        return false;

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
    
    /// <inheritdoc cref="Producator"/>
    [Flow]
    [Mixin(typeof(BypassManyMapper<,,>.Producator))]
    public sealed partial class AsyncProducator: IAsyncProducator<TIn>, IReadyNotifier
    {
        private AsyncSpooler<TOut, SingleSlot<TOut>> _output;
        
        private AsyncProducator(TMapper mapper, out IAsyncProducator<TIn> input, IAsyncProducator<TOut> output)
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