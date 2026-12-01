using Steelax.Pufflow.Abstractions;

namespace Steelax.Pufflow.Sdk.Test;

internal static partial class TestFlowSource<T>
{
    [Flow]
    public sealed partial class AsyncEnumerator : IAsyncEnumerator<T>
    {
        private readonly IAsyncEnumerator<T> _enumerator;
        
        private AsyncEnumerator([Configurable] IAsyncEnumerable<T> enumerable, out IAsyncEnumerator<T> output, FlowContext context)
        {
            _enumerator = enumerable.GetAsyncEnumerator(context.Token);
            output = this;
        }
        
        public ValueTask<bool> MoveNextAsync() => _enumerator.MoveNextAsync();

        public T Current => _enumerator.Current;

        public ValueTask DisposeAsync() => _enumerator.DisposeAsync();
    }
}
