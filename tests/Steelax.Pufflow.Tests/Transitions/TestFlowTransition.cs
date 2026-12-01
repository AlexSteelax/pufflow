namespace Steelax.Pufflow.Tests.Transitions;

internal static partial class TestFlowTransition<T>
{
    [Flow]
    public partial class AsyncEnumerator
    {
        private AsyncEnumerator(IAsyncEnumerator<T> input, out IAsyncEnumerator<T> output)
        {
            output = input;
        }
    }
    
    [Flow]
    public partial class AsyncConsumator
    {
        private AsyncConsumator(IAsyncConsumator<T> input, out IAsyncConsumator<T> output)
        {
            output = input;
        }
    }
}