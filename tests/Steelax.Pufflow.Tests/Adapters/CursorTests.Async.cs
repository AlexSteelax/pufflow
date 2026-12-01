using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Tests.Adapters;

public static partial class CursorTests
{
    /// <summary>
    ///     Tests for the asynchronous peek/ack cursor (<see cref="AsyncCursor{T}"/>): the held-value
    ///     short-circuit of <see cref="AsyncCursor{T}.WaitToReadAsync"/> and its delegation to the source.
    /// </summary>
    public sealed class Async
    {
        private const int TimeoutMs = 5_000;

        [Fact]
        public async Task WaitToReadAsync_ReturnsTrueImmediately_WhenValueIsHeld()
        {
            var channel = new NotifiedChannel<int>(1);
            var cursor = new AsyncCursor<int>(channel.GetReader());

            Assert.True(channel.GetWriter().TryWrite(42));
            Assert.True(cursor.TryPeek(out var held));
            Assert.Equal(42, held);

            // The held value short-circuits the wait without consulting the source.
            Assert.True(await cursor.WaitToReadAsync());
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task WaitToReadAsync_WaitsForData_WhenEmpty()
        {
            var channel = new NotifiedChannel<int>(1);
            var cursor = new AsyncCursor<int>(channel.GetReader());

            var pending = cursor.WaitToReadAsync().AsTask();

            // Not yet resolved: the cursor delegates to the source's awaitable.
            Assert.False(pending.IsCompleted);

            channel.GetWriter().TryWrite(7);

            Assert.True(await pending.WaitAsync(TestContext.Current.CancellationToken));
            Assert.True(cursor.TryPeek(out var value));
            Assert.Equal(7, value);
        }

        [Fact]
        public async Task WaitToReadAsync_ReturnsFalse_AtCompletion()
        {
            var channel = new NotifiedChannel<int>(1);
            var cursor = new AsyncCursor<int>(channel.GetReader());

            channel.GetWriter().TryComplete();

            Assert.False(await cursor.WaitToReadAsync());
        }

        [Fact]
        public async Task PeekAck_AdvancesOverAsyncSource()
        {
            var channel = new NotifiedChannel<int>(1);
            var cursor = new AsyncCursor<int>(channel.GetReader());
            var writer = channel.GetWriter();

            Assert.True(writer.TryWrite(1));
            Assert.True(cursor.TryPeek(out var first));
            Assert.Equal(1, first);

            cursor.Ack();
            Assert.True(writer.TryWrite(2));

            Assert.True(await cursor.WaitToReadAsync());
            Assert.True(cursor.TryPeek(out var second));
            Assert.Equal(2, second);
        }

        [Fact]
        public async Task IsCompleted_AfterDrainAndCompletion()
        {
            var channel = new NotifiedChannel<int>(1);
            var cursor = new AsyncCursor<int>(channel.GetReader());
            var writer = channel.GetWriter();

            Assert.True(writer.TryWrite(9));
            Assert.True(cursor.TryPeek(out _));
            cursor.Ack();
            writer.TryComplete();

            Assert.False(await cursor.WaitToReadAsync());
            Assert.False(cursor.TryPeek(out _));
            Assert.True(cursor.IsCompleted);
        }
    }
}
