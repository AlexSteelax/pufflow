using Steelax.Pufflow.Abstractions;
using Steelax.Pufflow.Sdk.Test.Common;
using Steelax.Toolkit.HighPerformance.Concurrency.Primitives;

namespace Steelax.Pufflow.Sdk.Test;

internal static partial class TestFlowSink<T>
{
    [Flow]
    public sealed partial class AsyncEnumerator
    {
        private readonly IAsyncEnumerator<T> _input;
        private readonly ReadOnlyQueue<T>? _output;
        private readonly CompleteSignal? _moveNext;
        
        private AsyncEnumerator([Configurable] ReadOnlyQueue<T>? output, CompleteSignal? moveNext, IAsyncEnumerator<T> input, FlowContext context)
        {
            _input = input;
            _output = output;
            _moveNext = moveNext;
            
            context.RegisterBackgroundProcess(static (context, @this) => @this.LoopAsync(context), this);
        }

        private async Task LoopAsync(CancellationToken token)
        {
            try
            {
                while (!token.IsCancellationRequested)
                {
                    if (_moveNext is not null)
                        await _moveNext.WaitToReadyAsync();

                    if (!await _input.MoveNextAsync())
                        break;
                    
                    _output?.Enqueue(_input.Current, token);
                }

                token.ThrowIfCancellationRequested();
            }
            finally
            {
                _output?.Complete();
            }
        }
    }
}