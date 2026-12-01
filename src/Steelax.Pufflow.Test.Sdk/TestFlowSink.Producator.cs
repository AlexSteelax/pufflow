using JinShil.MixinSourceGenerator;
using Steelax.Pufflow.Abstractions;
using Steelax.Pufflow.Sdk.Test.Common;
using Steelax.Toolkit.HighPerformance.Concurrency.Primitives;

namespace Steelax.Pufflow.Sdk.Test;

internal static partial class TestFlowSink<T>
{
    [Flow]
    public sealed partial class Producator
    {
        private readonly NotifiedChannel<T>.ChannelReader _reader;
        private readonly ReadOnlyQueue<T>? _output;
        private readonly CompleteSignal? _moveNext;
        
        private Producator([Configurable] ReadOnlyQueue<T>? output, bool notify, CompleteSignal? moveNext, out IProducator<T> input, FlowContext context)
        {
            var channel = new NotifiedChannel<T>(1);
            var writer = channel.GetWriter(notify);
            
            _output = output;
            _moveNext = moveNext;
            _reader = channel.GetReader(false);

            input = writer;
            context.RegisterBackgroundProcess(static (context, @this) => @this.LoopAsync(context), this);
            context.OnCancelled(token => writer.TryComplete(new OperationCanceledException(token)));
        }

        [MixinIgnore]
        private ValueTask<bool> WaitToReadAsync()
        {
            Thread.Yield();
            return ValueTask.FromResult(!_reader.IsCompleted);
        }

        private async Task LoopAsync(CancellationToken token)
        {
            try
            {
                while (!token.IsCancellationRequested)
                {
                    if (_moveNext is not null)
                        await _moveNext.WaitToReadyAsync();
                    
                    if (_reader.TryRead(out var item))
                    {
                        _output?.Enqueue(item, token);
                        continue;
                    }

                    if (await WaitToReadAsync())
                        continue;

                    // Final read: surfaces a completion fault, and delivers any trailing item (e.g. a bare
                    // progress carrier emitted at stream end) instead of discarding it.
                    if (_reader.TryRead(out var last))
                        _output?.Enqueue(last, token);

                    return;
                }
                
                token.ThrowIfCancellationRequested();
            }
            finally
            {
                _output?.Complete();
            }
        }
    }

    [Flow]
    [Mixin(typeof(TestFlowSink<>.Producator))]
    public sealed partial class AsyncProducator
    {
        private AsyncProducator([Configurable] ReadOnlyQueue<T>? output, bool notify, CompleteSignal? moveNext, out IAsyncProducator<T> input, FlowContext context)
        {
            var channel = new NotifiedChannel<T>(1);
            var writer = channel.GetWriter(notify);
            
            _output = output;
            _moveNext = moveNext;
            _reader = channel.GetReader(false);

            input = writer;
            context.RegisterBackgroundProcess(static (context, @this) => @this.LoopAsync(context), this);
            context.OnCancelled(token => writer.TryComplete(new OperationCanceledException(token)));
        }
        
        private ValueTask<bool> WaitToReadAsync() => _reader.WaitToReadAsync();
    }
}