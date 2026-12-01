using System.Runtime.CompilerServices;
using JinShil.MixinSourceGenerator;
using Steelax.Pufflow.Adapters;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Transforms;

internal static partial class BypassFilter<TValue, TFilter>
{
    /// <summary>
    ///     A push carrier filter: values failing the predicate are dropped. A bare watermark parked in the spool is
    ///     coalesced into the next forwarded carrier (the later watermark wins), so progress never regresses.
    ///     Watermarks in the stream are non-decreasing (None, equal, or strictly greater).
    /// </summary>
    [Flow]
    public sealed partial class ProducatorCarrier: IProducator<Carrier<TValue>>, IReadyNotifier
    {
        private TFilter _filter;
        [MixinIgnore] private Spooler<Carrier<TValue>,CarrierSingleSlot<TValue>> _output;

        private ProducatorCarrier(TFilter filter, out IProducator<Carrier<TValue>> input, IProducator<Carrier<TValue>> output)
        {
            _filter = filter;
            _output = Adapter.GetSpooler(output);
            
            input = this;
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryWrite(Carrier<TValue> item)
        {
            _output.Flush();
            
            if (!_output.HasCapacity)
                return false;
            
            if (item.HasValue && _filter.Match(item.Value))
                return TryCompactWrite(item);
            
            if (item.HasWatermark)
                return TryCompactWrite(item.OnlyWatermark());
            
            return true;
        }

        // TODO(carrier-spool): extract a carrier-aware spool wrapper (Spooler<Carrier<TValue>, …> + parked-bare
        // coalescing into the next forwarded carrier) — see the commented block below; the invariant-based tests
        // (CarrierEqual) already guard its correctness.
        private bool TryCompactWrite(scoped in Carrier<TValue> item)
        {
            // if (item.HasWatermark)
            // {
            //     // Coalesce a parked bare watermark into this item when its watermark covers it.
            //     ref var buffer = ref _output.GetPinnableBufferReference();
            //
            //     if (!buffer.IsEmpty)
            //     {
            //         ref var buffered = ref buffer.Peek();
            //         
            //         if (buffered is { HasValue: false, HasWatermark: true } && item.Watermark >= buffered.Watermark)
            //             buffer.TryDequeue(out _);
            //     }
            // }
            
            return _output.TryWrite(item);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryComplete(Exception? ex = null) => _output.TryComplete(ex);
        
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
    
    /// <inheritdoc cref="BypassFilter{TValue, TFilter}.ProducatorCarrier"/>
    [Flow]
    [Mixin(typeof(BypassFilter<, >.ProducatorCarrier))]
    public sealed partial class AsyncProducatorCarrier: IAsyncProducator<Carrier<TValue>>, IReadyNotifier
    {
        private AsyncSpooler<Carrier<TValue>,CarrierSingleSlot<TValue>> _output;
        
        private AsyncProducatorCarrier(TFilter filter, out IAsyncProducator<Carrier<TValue>> input, IAsyncProducator<Carrier<TValue>> output)
        {
            _filter = filter;
            _output = Adapter.GetAsyncSpooler(output);

            input = this;
        }
    
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask<bool> WaitToWriteAsync() => _output.WaitToWriteAsync();
    }
}