using System.Diagnostics.CodeAnalysis;
using Steelax.Pufflow.Adapters;
using Steelax.Pufflow.Common;
using Steelax.Toolkit.HighPerformance.Concurrency.Primitives;
using static Steelax.Toolkit.HighPerformance.AdvanceBitOperations;

namespace Steelax.Pufflow.Operators.Chunking;

internal static partial class BypassChunking<T, TChunk, TBuilder>
    where TBuilder : struct, IChunkBuilder<T, TChunk>
{
    [Flow]
    public sealed partial class AsyncConsumator : IAsyncConsumator<TChunk>, IDisposable
    {
        private const int ReadySignal = 0;
        private const int LingerSignal = 1;
        
        private readonly FanInSlim _signal;
        private readonly ObservableReader<T> _reader;
        
        private TBuilder _chunker;

        private readonly WatchTimer<FanInSlim> _lingerWatcher;
        private readonly IDisposable _readyNotifierToken;

        private readonly TimeSpan _linger;

        private uint _ready;
        
        private AsyncConsumator(TBuilder chunker, TimeSpan linger, TimeProvider? timeProvider, IAsyncConsumator<T> reader, out IAsyncConsumator<TChunk> target, FlowContext context)
        {
            _linger = linger;
            _chunker = chunker;
            _signal = new FanInSlim();
            _reader = Adapter.GetObservableReader(reader);
            target = this;
            
            _readyNotifierToken = _reader.OnReady(_signal.GetSignalCallback(ReadySignal).Handler);
            _lingerWatcher = new WatchTimer<FanInSlim>(static signal => signal.Signal(LingerSignal), _signal, timeProvider);
            
            context.OnCancelled(_ => _signal.Complete());
            
            // Seed a fake readiness bit so a consumer waiting without an initial TryRead does not
            // hang (one idle pass in exchange for simplicity).
            SetBit(ref _ready, ReadySignal);
        }
    
        public bool TryRead([MaybeNullWhen(false)] out TChunk chunk)
        {
            // The signal completed — normally or with a fault.
            if (_signal.IsCompleted)
            {
                _ready = 0;
                return _chunker.TryTake(out chunk);
            }
            
            Repeat:

            while (IsBitSet(_ready, ReadySignal))
            {
                T? originalItem;
                
                try
                {
                    if (!_reader.TryRead(out originalItem))
                    {
                        UnsetBit(ref _ready, ReadySignal);
                        break;
                    }
                }
                catch
                {
                    Debug.Assert(_reader.IsCompleted);
                    
                    _lingerWatcher.Stop();
                    
                    if (_chunker.TryTake(out chunk))
                        return true;
                    
                    _signal.Complete();
                    UnsetBit(ref _ready, ReadySignal);
                    throw;
                }
                
                // Hand off a chunk when needed and park the incoming value; the hand-off happens
                // immediately when the chunk fills with this value.
                var prepared = _chunker.TryTakeOrAppend(originalItem, out chunk);

                // Arm the linger on the first element.
                if (_chunker.Count == 1)
                    _lingerWatcher.Start(_linger);

                // ReSharper disable once InvertIf
                if (prepared)
                {
                    Debug.Assert(chunk is not null);
                    return true;
                }
            }

            if (_reader.IsCompleted)
            {
                _lingerWatcher.Stop();
            
                if (_chunker.TryTake(out chunk))
                    return true;
                
                _signal.Complete();
                _reader.TryRead(out _);
            
                return false;
            }
            
            // The linger fired — flush the chunk.
            if (TryUnsetBit(ref _ready, LingerSignal) && _chunker.TryTake(out chunk))
                return true;
            
            _ready |= _signal.Take();

            if (HasAnyBits(_ready))
                goto Repeat;
            
            chunk = default!;
            return false;
        }

        public bool IsCompleted => !HasAnyBits(_ready) && _signal.IsCompleted;

        public ValueTask<bool> WaitToReadAsync() => HasAnyBits(_ready)
            ? ValueTask.FromResult(true)
            : _signal.WaitAsync();

        public void Dispose()
        {
            _readyNotifierToken.Dispose();
            _lingerWatcher.Dispose();
            _chunker.Dispose();
        }
    }
}