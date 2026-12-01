using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Tests.Adapters;

public static partial class CursorTests
{
    public sealed class Peek
    {
        [Fact]
        public void TryPeek_ReturnsHeldValueUntilAck()
        {
            var channel = new NotifiedChannel<int>(2);
            var writer = channel.GetWriter();
            var cursor = new Cursor<int>(channel.GetReader());

            Assert.True(writer.TryWrite(1));
            Assert.True(writer.TryWrite(2));

            Assert.True(cursor.TryPeek(out var first));
            Assert.Equal(1, first);
            Assert.True(cursor.TryPeek(out var held));
            Assert.Equal(1, held);

            cursor.Ack();

            Assert.True(cursor.TryPeek(out var second));
            Assert.Equal(2, second);
        }

        [Fact]
        public void TryPeek_EmptySource_ReturnsFalse()
        {
            var cursor = new Cursor<int>(new NotifiedChannel<int>(1).GetReader());

            Assert.False(cursor.TryPeek(out _));
        }

        [Fact]
        public void TryPeek_FindsValueArrivedAfterEmptyRead()
        {
            var channel = new NotifiedChannel<int>(1);
            var cursor = new Cursor<int>(channel.GetReader());

            Assert.False(cursor.TryPeek(out _));

            Assert.True(channel.GetWriter().TryWrite(42));

            Assert.True(cursor.TryPeek(out var value));
            Assert.Equal(42, value);
        }

        [Fact]
        public void Ack_WithoutPendingValue_IsNoOp()
        {
            var channel = new NotifiedChannel<int>(1);
            var cursor = new Cursor<int>(channel.GetReader());
            var writer = channel.GetWriter();

            Assert.True(writer.TryWrite(7));
            cursor.Ack();

            Assert.True(cursor.TryPeek(out var value));
            Assert.Equal(7, value);
        }

        [Fact]
        public void Ack_OnTrulyEmptySource_RemainsEmpty()
        {
            var channel = new NotifiedChannel<int>(1);
            var cursor = new Cursor<int>(channel.GetReader());

            cursor.Ack();

            Assert.False(cursor.TryPeek(out _));
            Assert.False(cursor.IsCompleted);
        }

        [Fact]
        public void Ack_AdvancesThroughSequence()
        {
            var channel = new NotifiedChannel<int>(3);
            var writer = channel.GetWriter();
            var cursor = new Cursor<int>(channel.GetReader());

            Assert.True(writer.TryWrite(1));
            Assert.True(writer.TryWrite(2));
            Assert.True(writer.TryWrite(3));

            var read = new List<int>();
            while (cursor.TryPeek(out var value))
            {
                read.Add(value);
                cursor.Ack();
            }

            Assert.Equal([1, 2, 3], read);
        }

        [Fact]
        public void TryPeek_EmptySource_SetsDefaultOutValue()
        {
            var cursor = new Cursor<int>(new NotifiedChannel<int>(1).GetReader());

            Assert.False(cursor.TryPeek(out var value));
            Assert.Equal(0, value);
        }
    }
}
