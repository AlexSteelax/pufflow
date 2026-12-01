using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using JinShil.MixinSourceGenerator;

namespace Steelax.Pufflow.Operators.Transforms;

internal static partial class BypassFilter<TValue, TFilter>
{
    /// <summary>Drops values that fail the predicate and forwards the rest.</summary>
    [Flow]
    public sealed partial class Consumator: IConsumator<TValue>, IReadyNotifier
    {
        private TFilter _filter;
        [MixinIgnore] private readonly IConsumator<TValue> _reader;
        
        private Consumator(TFilter filter, IConsumator<TValue> reader, out IConsumator<TValue> target)
        {
            _filter = filter;
            _reader = reader;
            target = this;
        }
        
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryRead([MaybeNullWhen(false)] out TValue item)
        {
            while (_reader.TryRead(out item))
            {
                if (_filter.Match(item))
                    return true;
            }

            item = default;
            return false;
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
    
    /// <inheritdoc cref="BypassFilter{TValue, TFilter}.Consumator"/>
    [Flow]
    [Mixin(typeof(BypassFilter<, >.Consumator))]
    public sealed partial class AsyncConsumator: IAsyncConsumator<TValue>, IReadyNotifier
    {
        [MixinIgnore] private readonly IAsyncConsumator<TValue> _reader;
        
        private AsyncConsumator(TFilter filter, IAsyncConsumator<TValue> reader, out IAsyncConsumator<TValue> target)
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