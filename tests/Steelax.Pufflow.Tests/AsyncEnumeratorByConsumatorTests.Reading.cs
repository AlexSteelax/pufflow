namespace Steelax.Pufflow.Tests;

public static partial class AsyncEnumeratorByConsumatorTests
{
    /// <summary>
    ///     The pull path: values become available through <see cref="AsyncEnumeratorByConsumator{T}.MoveNextAsync"/>
    ///     as the bounded source is written and drained.
    /// </summary>
    public sealed class Reading
    {
        [Fact(Timeout = TimeoutMs)]
        public async Task Reads_ValuesInOrder_AndCompletes()
        {
            var (writer, enumerator) = Create(capacity: 3);

            await using var _ = AttachWatchDog(writer, TestContext.Current.CancellationToken);
            
            Assert.True(writer.TryWrite(1));
            Assert.True(writer.TryWrite(2));
            Assert.True(writer.TryWrite(3));

            writer.TryComplete();

            var values = new List<int>();

            while (await enumerator.MoveNextAsync())
                values.Add(enumerator.Current);

            Assert.Equal([1, 2, 3], values);
            Assert.False(await enumerator.MoveNextAsync());
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task EmptySource_CompletesImmediately()
        {
            var (writer, enumerator) = Create();
            
            await using var _ = AttachWatchDog(writer, TestContext.Current.CancellationToken);

            writer.TryComplete();

            Assert.False(await enumerator.MoveNextAsync());
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task BoundedSource_BackpressuresUntilPulled()
        {
            var (writer, enumerator) = Create(capacity: 1);
            
            await using var _ = AttachWatchDog(writer, TestContext.Current.CancellationToken);

            Assert.True(writer.TryWrite(1));
            Assert.False(writer.TryWrite(2)); // full — the adapter pulls on demand

            Assert.True(await enumerator.MoveNextAsync());
            Assert.Equal(1, enumerator.Current);

            Assert.True(writer.TryWrite(2)); // room freed by the pull
            Assert.True(await enumerator.MoveNextAsync());
            Assert.Equal(2, enumerator.Current);

            writer.TryComplete();
            Assert.False(await enumerator.MoveNextAsync());
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task NotifierDisabled_StillDelivers()
        {
            // canNotify: false — the source cannot raise readiness callbacks, so the enumerator must behave
            // purely through WaitToReadAsync (the fallback bridge).
            var (writer, enumerator) = Create(canNotify: false);
            
            await using var _ = AttachWatchDog(writer, TestContext.Current.CancellationToken);
            
            Assert.True(writer.TryWrite(42));

            Assert.True(await enumerator.MoveNextAsync());
            Assert.Equal(42, enumerator.Current);

            writer.TryComplete();
            Assert.False(await enumerator.MoveNextAsync());
        }
    }
}
