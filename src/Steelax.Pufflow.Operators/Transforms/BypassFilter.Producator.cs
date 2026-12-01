using System.Runtime.CompilerServices;
using JinShil.MixinSourceGenerator;
using Steelax.Toolkit.HighPerformance.Primitives;

namespace Steelax.Pufflow.Operators.Transforms;

internal static partial class BypassFilter<TValue, TFilter>
{
    /// <summary>Drops values that fail the predicate and forwards the rest.</summary>
    [Flow]
    public sealed partial class Producator: IProducator<TValue>, IReadyNotifier
    {
        private TFilter _filter;
        [MixinIgnore] private Adapters.Spooler<TValue, SingleSlot<TValue>> _output;
        
        private Producator(TFilter filter, out IProducator<TValue> input, IProducator<TValue> output)
        {
            _filter = filter;
            _output = Adapter.GetSpooler(output);
            
            input = this;
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryWrite(TValue item)
        {
            _output.Flush();
            
            if (!_output.HasCapacity)
                return false;
            
            return !_filter.Match(item) || _output.TryWrite(item);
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
    
    /// <inheritdoc cref="BypassFilter{TValue, TFilter}.Producator"/>
    [Flow]
    [Mixin(typeof(BypassFilter<, >.Producator))]
    public sealed partial class AsyncProducator: IAsyncProducator<TValue>, IReadyNotifier
    {
        private Adapters.AsyncSpooler<TValue, SingleSlot<TValue>> _output;
        
        private AsyncProducator(TFilter filter, out IAsyncProducator<TValue> input, IAsyncProducator<TValue> output)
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