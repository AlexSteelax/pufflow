namespace Steelax.Pufflow.Tests;

public static partial class AsyncEnumeratorByConsumatorTests
{
    /// <summary>
    ///     The fault path: an upstream fault surfaces through <see cref="AsyncEnumeratorByConsumator{T}.MoveNextAsync"/>.
    /// </summary>
    public sealed class Faults
    {
        [Fact]
        public async Task SourceFault_PropagatesThroughMoveNext()
        {
            var error = new InvalidOperationException("Source failed");
            var enumerator = new AsyncEnumeratorByConsumator<int>(new ThrowingConsumator(error));

            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => enumerator.MoveNextAsync().AsTask());

            Assert.Same(error, ex);
        }
    }
}
