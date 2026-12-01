using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Tests.Adapters;

public static partial class CursorTests
{
    public sealed class Completion
    {
        [Fact]
        public void IsCompleted_FalseWhileValuePending()
        {
            var channel = new NotifiedChannel<int>(1);
            var cursor = new Cursor<int>(channel.GetReader());

            Assert.True(channel.GetWriter().TryWrite(1));
            Assert.True(cursor.TryPeek(out _));
            Assert.False(cursor.IsCompleted);
        }

        [Fact]
        public void IsCompleted_TrueAfterDrainAndSourceCompletion()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = channel.GetWriter();
            var cursor = new Cursor<int>(channel.GetReader());

            Assert.True(writer.TryWrite(1));
            Assert.True(cursor.TryPeek(out _));
            cursor.Ack();
            writer.TryComplete();

            Assert.False(cursor.TryPeek(out _));
            Assert.True(cursor.IsCompleted);
        }

        [Fact]
        public void IsCompleted_FalseWhenSourceNotCompleted()
        {
            var cursor = new Cursor<int>(new NotifiedChannel<int>(1).GetReader());

            Assert.False(cursor.IsCompleted);
            Assert.False(cursor.TryPeek(out _));
            Assert.False(cursor.IsCompleted);
        }

        [Fact]
        public void IsCompleted_FalseWhileHeldValuePending_EvenAfterSourceCompletion()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = channel.GetWriter();
            var cursor = new Cursor<int>(channel.GetReader());

            Assert.True(writer.TryWrite(1));
            Assert.True(cursor.TryPeek(out _));
            writer.TryComplete();

            // The held value is still pending: completion waits until it is acknowledged.
            Assert.False(cursor.IsCompleted);
            Assert.True(cursor.TryPeek(out var value));
            Assert.Equal(1, value);

            cursor.Ack();

            Assert.False(cursor.TryPeek(out _));
            Assert.True(cursor.IsCompleted);
        }

        [Fact]
        public void IsCompleted_TrueAfterDrainLoopAndSourceCompletion()
        {
            var channel = new NotifiedChannel<int>(3);
            var writer = channel.GetWriter();
            var cursor = new Cursor<int>(channel.GetReader());

            Assert.True(writer.TryWrite(1));
            Assert.True(writer.TryWrite(2));
            Assert.True(writer.TryWrite(3));

            while (cursor.TryPeek(out _))
                cursor.Ack();

            writer.TryComplete();

            Assert.False(cursor.TryPeek(out _));
            Assert.True(cursor.IsCompleted);
        }
    }
}
