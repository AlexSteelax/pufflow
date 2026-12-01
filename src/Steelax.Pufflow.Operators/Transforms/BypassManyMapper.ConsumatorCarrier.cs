using System.Runtime.CompilerServices;
using JinShil.MixinSourceGenerator;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Transforms;

internal static partial class BypassManyMapper<TIn, TOut, TMapper>
{
    /// <summary>
    /// 
    /// </summary>
    [Flow]
    public sealed partial class ConsumatorCarrier: IConsumator<Carrier<TOut>>, IReadyNotifier
    {
        private TMapper _mapper;
        [MixinIgnore] private Adapters.Cursor<Carrier<TIn>> _reader;
        
        private ConsumatorCarrier(TMapper mapper, IConsumator<Carrier<TIn>> reader, out IConsumator<Carrier<TOut>> target)
        {
            _mapper = mapper;
            _reader = Adapter.GetCursor(reader);

            target = this;
        }
        
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryRead(out Carrier<TOut> item)
        {
            var watermark = Watermark.Nothing;
            
            MoveNext:

            if (_mapper.TryRead(out var targetItem))
            {
                item = new Carrier<TOut>(targetItem, watermark);
                return true;
            }
            
            _reader.Ack();
            
            if (_reader.TryPeek(out var originItem))
            {
                if (originItem.Watermark > watermark)
                    watermark = originItem.Watermark;
                
                // Re-enter the iterator drain immediately. The watermark is a local variable, so it is
                // carried only with the first emitted message and the rest carry None. This matches the
                // contract: progress is committed via acknowledgement of the second-to-last watermark,
                // and a value is unrelated to progress, so a carrier may bear a newer watermark.
                if (originItem.HasValue)
                {
                    _mapper.Reset(originItem.Value);
                    goto MoveNext;
                }
            }
            
            // Guard against a mapper yielding nothing so the watermark is not lost; bare-watermark
            // carriers — the stream's heartbeat — also land on this path.
            if (watermark.IsNothing)
            {
                item = default;
                return false;
            }
            
            item = new Carrier<TOut>(watermark);
            return true;
        }
        
        /// <inheritdoc/>
        public bool IsCompleted
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get => _mapper.IsCompleted && _reader.IsCompleted;
        }
        
        /// <inheritdoc/>
        public bool CanNotify => _reader.GetPinnableReference() is IReadyNotifier;
        
        /// <inheritdoc/>
        public IDisposable OnReady(Action action)
        {
            if (_reader.GetPinnableReference() is IReadyNotifier notifier)
                return notifier.OnReady(action);
        
            throw new NotSupportedException();
        }
    }
    
    /// <inheritdoc cref="ConsumatorCarrier"/>
    [Flow]
    [Mixin(typeof(BypassManyMapper<,,>.ConsumatorCarrier))]
    public sealed partial class AsyncConsumatorCarrier: IAsyncConsumator<Carrier<TOut>>, IReadyNotifier
    {
        [MixinIgnore] private Adapters.AsyncCursor<Carrier<TIn>> _reader;
        
        private AsyncConsumatorCarrier(TMapper mapper, IAsyncConsumator<Carrier<TIn>> reader, out IAsyncConsumator<Carrier<TOut>> target)
        {
            _mapper = mapper;
            _reader = Adapter.GetAsyncCursor(reader);

            target = this;
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask<bool> WaitToReadAsync() => _mapper.IsCompleted ? _reader.WaitToReadAsync() : ValueTask.FromResult(true);
    }
}