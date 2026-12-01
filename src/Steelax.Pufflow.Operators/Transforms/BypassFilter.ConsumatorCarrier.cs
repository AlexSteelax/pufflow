using System.Runtime.CompilerServices;
using JinShil.MixinSourceGenerator;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Transforms;

internal static partial class BypassFilter<TValue, TFilter>
{
    /// <summary>
    ///     A pull carrier filter: values failing the predicate are dropped. A rejected carrier's watermark folds
    ///     into the next forwarded carrier when available, otherwise it surfaces as bare progress — downstream is
    ///     guaranteed non-decreasing progress that closes on the input maximum (the envelope shape is internal).
    /// </summary>
    [Flow]
    public sealed partial class ConsumatorCarrier: IConsumator<Carrier<TValue>>, IReadyNotifier
    {
        private TFilter _filter;
        [MixinIgnore] private readonly IConsumator<Carrier<TValue>> _reader;
        
        private ConsumatorCarrier(TFilter filter, IConsumator<Carrier<TValue>> reader, out IConsumator<Carrier<TValue>> target)
        {
            _filter = filter;
            _reader = reader;
            target = this;
        }
        
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryRead(out Carrier<TValue> item)
        {
            var watermark = Watermark.Nothing;
            
            while (_reader.TryRead(out item))
            {
                if (item.HasValue)
                {
                    if (_filter.Match(item.Value))
                    {
                        if (item.Watermark > watermark)
                            watermark = item.Watermark;
                        
                        item = item.WithWatermark(watermark);
                        return true;
                    }
                }

                if (item.Watermark > watermark)
                    watermark = item.Watermark;
            }

            // The accumulated watermark surfaces as bare progress whenever the loop exhausts with a held value
            // (a trailing bare at stream end, or an intermediate one when the reader paused) — progress never
            // regresses and closes on the input maximum.
            if (watermark.IsNothing)
            {
                item = default;
                return false;
            }
            
            item = new Carrier<TValue>(watermark);
            return true;
        }

        /// <inheritdoc/>
        public bool IsCompleted
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get => _reader.IsCompleted;
        }
        
        /// <inheritdoc/>
        public bool CanNotify => _reader is IReadyNotifier;

        /// <inheritdoc/>
        public IDisposable OnReady(Action action)
        {
            if (_reader is IReadyNotifier notifier)
                return notifier.OnReady(action);

            throw new NotSupportedException();
        }
    }
    
    /// <inheritdoc cref="BypassFilter{TValue, TFilter}.ConsumatorCarrier"/>
    [Flow]
    [Mixin(typeof(BypassFilter<, >.ConsumatorCarrier))]
    public sealed partial class AsyncConsumatorCarrier: IAsyncConsumator<Carrier<TValue>>, IReadyNotifier
    {
        [MixinIgnore] private readonly IAsyncConsumator<Carrier<TValue>> _reader;
        
        private AsyncConsumatorCarrier(TFilter filter, IAsyncConsumator<Carrier<TValue>> reader, out IAsyncConsumator<Carrier<TValue>> target)
        {
            _filter = filter;
            _reader = reader;
            target = this;
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask<bool> WaitToReadAsync() => _reader.WaitToReadAsync();
    }
}