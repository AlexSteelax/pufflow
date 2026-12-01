using JinShil.MixinSourceGenerator;
using Steelax.Pufflow.Abstractions;
using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Sdk.Test;

internal static partial class TestFlowSource<T>
{
    [Flow]
    public sealed partial class Consumator
    {
        private readonly NotifiedChannel<T>.ChannelWriter _writer;
        private readonly IAsyncEnumerable<T> _enumerable;
        
        private Consumator([Configurable] IAsyncEnumerable<T> enumerable, bool notify, out IConsumator<T> output, FlowContext context)
        {
            var channel = new NotifiedChannel<T>(2);

            _enumerable = enumerable;
            _writer = channel.GetWriter(false);
            
            output = channel.GetReader(notify);
            context.RegisterBackgroundProcess(static (context, @this) => @this.LoopAsync(context), this);
            context.OnCancelled(token => _writer.TryComplete(new OperationCanceledException(token)));
        }

        private async Task LoopAsync(CancellationToken token)
        {
            try
            {
                await foreach (var item in _enumerable.WithCancellation(token).ConfigureAwait(false))
                {
                    while (!token.IsCancellationRequested)
                    {
                        if (_writer.TryWrite(item))
                            break;

                        if (!await _writer.WaitToWriteAsync())
                            return;
                    }
                }
                
                token.ThrowIfCancellationRequested();
            }
            catch (Exception ex)
            {
                _writer.TryComplete(ex);
            }
            finally
            {
                _writer.TryComplete();
            }
        }
    }

    [Flow]
    [Mixin(typeof(TestFlowSource<>.Consumator))]
    public sealed partial class AsyncConsumator
    {
        private AsyncConsumator([Configurable] IAsyncEnumerable<T> enumerable, bool notify, out IAsyncConsumator<T> output, FlowContext context)
        {
            var channel = new NotifiedChannel<T>(2);

            _enumerable = enumerable;
            _writer = channel.GetWriter(false);
            
            output = channel.GetReader(notify);
            context.RegisterBackgroundProcess(static (context, @this) => @this.LoopAsync(context), this);
            context.OnCancelled(token => _writer.TryComplete(new OperationCanceledException(token)));
        }
    }
}
