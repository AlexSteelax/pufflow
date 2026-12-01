using JinShil.MixinSourceGenerator;
using Steelax.Pufflow.Abstractions;

namespace Steelax.Pufflow.Sdk.Test;

internal static partial class TestFlowSource<T>
{
    [Flow]
    public sealed partial class Producator
    {
        private readonly IAsyncEnumerable<T> _enumerable;
        [MixinIgnore] private readonly IProducator<T> _output;
        
        private Producator([Configurable] IAsyncEnumerable<T> enumerable, IProducator<T> output, FlowContext context)
        {
            _enumerable = enumerable;
            _output = output;
            context.RegisterBackgroundProcess(static (context, @this) => @this.LoopAsync(context), this);
        }

        [MixinIgnore]
        private static ValueTask<bool> WaitToWriteAsync()
        {
            Thread.Yield();
            return ValueTask.FromResult(true);
        }
        
        private async Task LoopAsync(CancellationToken token)
        {
            try
            {
                await foreach (var item in _enumerable.WithCancellation(token).ConfigureAwait(false))
                {
                    while (!token.IsCancellationRequested)
                    {
                        if (_output.TryWrite(item))
                            break;
                        
                        await WaitToWriteAsync();
                    }
                }
                
                token.ThrowIfCancellationRequested();
                
                while (!_output.TryComplete())
                    await WaitToWriteAsync();
            }
            catch (Exception ex)
            {
                _output.TryComplete(ex);
            }
        }
    }

    [Flow]
    [Mixin(typeof(TestFlowSource<>.Producator))]
    public sealed partial class AsyncProducator
    {
        [MixinIgnore] private readonly IAsyncProducator<T> _output;
        
        private AsyncProducator([Configurable] IAsyncEnumerable<T> enumerable, IAsyncProducator<T> output, FlowContext context)
        {
            _enumerable = enumerable;
            _output = output;
            context.RegisterBackgroundProcess(static (context, @this) => @this.LoopAsync(context), this);
        }
        
        [MixinIgnore] private ValueTask<bool> WaitToWriteAsync() => _output.WaitToWriteAsync();
    }
}