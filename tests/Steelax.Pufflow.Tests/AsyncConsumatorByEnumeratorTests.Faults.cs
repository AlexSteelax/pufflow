namespace Steelax.Pufflow.Tests;

public static partial class AsyncConsumatorByEnumeratorTests
{
    /// <summary>
    ///     The fault path: an upstream fault surfaces through <see cref="IAsyncConsumator{T}.TryRead"/>, while
    ///     a cancellation fault is folded into completion.
    /// </summary>
    public sealed class Faults
    {
        [Fact]
        public void SourceFault_ThrowsOnRead()
        {
            var error = new InvalidOperationException("Source failed");
            var consumator = new AsyncConsumatorByEnumerator<int>(
                new FaultingEnumerator(error),
                TestContext.Current.CancellationToken);

            Assert.Same(error, Assert.Throws<InvalidOperationException>(() => consumator.TryRead(out _)));
        }

        [Fact]
        public async Task SourceFaultWithCancellation_TreatedAsCompletion()
        {
            var consumator = new AsyncConsumatorByEnumerator<int>(
                new FaultingEnumerator(new OperationCanceledException()),
                TestContext.Current.CancellationToken);

            Assert.False(consumator.TryRead(out _));
            Assert.True(consumator.IsCompleted);
            Assert.False(await consumator.WaitToReadAsync());
        }
    }
}
