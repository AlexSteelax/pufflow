using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using JinShil.MixinSourceGenerator;

namespace Steelax.Pufflow.Operators.Transforms;

internal static partial class BypassManyMapper<TIn, TOut, TMapper>
{
    /// <summary>
    /// 
    /// </summary>
    [Flow]
    public sealed partial class Consumator: IConsumator<TOut>, IReadyNotifier
    {
        private TMapper _mapper;
        [MixinIgnore] private Adapters.Cursor<TIn> _reader;
        
        private Consumator(TMapper mapper, IConsumator<TIn> reader, out IConsumator<TOut> target)
        {
            _mapper = mapper;
            _reader = Adapter.GetCursor(reader);
            target = this;
        }
        
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryRead([MaybeNullWhen(false)] out TOut item)
        {
            MoveNext:
            
            if (_mapper.TryRead(out item))
                return true;
            
            _reader.Ack();
            
            if (_reader.TryPeek(out var originItem))
            {
                _mapper.Reset(originItem);
                goto MoveNext;
            }

            item = default;
            return false;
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
    
    /// <inheritdoc cref="Consumator"/>
    [Flow]
    [Mixin(typeof(BypassManyMapper<,,>.Consumator))]
    public sealed partial class AsyncConsumator: IAsyncConsumator<TOut>, IReadyNotifier
    {
        [MixinIgnore] private readonly Adapters.AsyncCursor<TIn> _reader;
        
        private AsyncConsumator(TMapper mapper, IAsyncConsumator<TIn> reader, out IAsyncConsumator<TOut> target)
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