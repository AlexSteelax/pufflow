namespace Steelax.Pufflow.Tests;

public static partial class AsyncEnumeratorByConsumatorTests
{
    /// <summary>
    ///     The wait path: a move started on an empty source parks on <see cref="IAsyncConsumator{T}.WaitToReadAsync"/>
    ///     and resolves when data arrives.
    /// </summary>
    public sealed class Waiting
    {
        [Fact(Timeout = TimeoutMs)]
        public async Task MoveNext_WaitsForValueArrivingLater()
        {
            var (writer, enumerator) = Create();
            
            await using var _ = AttachWatchDog(writer, TestContext.Current.CancellationToken);

            // The first move parks on the source's wait: the channel is open but empty.
            var pending = enumerator.MoveNextAsync().AsTask();
            Assert.False(pending.IsCompleted);

            writer.TryWrite(7);

            Assert.True(await pending.WaitAsync(TestContext.Current.CancellationToken));
            Assert.Equal(7, enumerator.Current);
        }
    }
}
