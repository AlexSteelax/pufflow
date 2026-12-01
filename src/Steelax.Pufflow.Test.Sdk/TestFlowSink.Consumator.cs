using JinShil.MixinSourceGenerator;
using Steelax.Pufflow.Abstractions;
using Steelax.Pufflow.Sdk.Test.Common;
using Steelax.Toolkit.HighPerformance.Concurrency.Primitives;

namespace Steelax.Pufflow.Sdk.Test;

internal static partial class TestFlowSink<T>
{
    [Flow]
    public sealed partial class Consumator
    {
        [MixinIgnore] private readonly IConsumator<T> _input;
        private readonly ReadOnlyQueue<T>? _output;
        private readonly CompleteSignal? _moveNext;
        
        private Consumator([Configurable] ReadOnlyQueue<T>? output, CompleteSignal? moveNext, IConsumator<T> input, FlowContext context)
        {
            _input = input;
            _output = output;
            _moveNext = moveNext;
            
            context.RegisterBackgroundProcess(static (context, @this) => @this.LoopAsync(context), this);
        }

        [MixinIgnore]
        private ValueTask<bool> WaitToReadAsync()
        {
            Thread.Yield();
            return ValueTask.FromResult(!_input.IsCompleted);
        }

        private async Task LoopAsync(CancellationToken token)
        {
            try
            {
                while (!token.IsCancellationRequested)
                {
                    if (_moveNext is not null)
                        await _moveNext.WaitToReadyAsync();
                    
                    if (_input.TryRead(out var item))
                    {
                        _output?.Enqueue(item, token);
                        continue;
                    }

                    if (await WaitToReadAsync())
                        continue;

                    // Final read: surfaces a completion fault, and delivers any trailing item (e.g. a bare
                    // progress carrier emitted at stream end) instead of discarding it.
                    if (_input.TryRead(out var last))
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
    [Mixin(typeof(TestFlowSink<>.Consumator))]
    public sealed partial class AsyncConsumator
    {
        private readonly IAsyncConsumator<T> _input;
        
        private AsyncConsumator([Configurable] ReadOnlyQueue<T>? output, CompleteSignal? moveNext, IAsyncConsumator<T> input, FlowContext context)
        {
            _input = input;
            _output = output;
            _moveNext = moveNext;
            
            context.RegisterBackgroundProcess(static (context, @this) => @this.LoopAsync(context), this);
        }

        private ValueTask<bool> WaitToReadAsync() => _input.WaitToReadAsync();
    }
}