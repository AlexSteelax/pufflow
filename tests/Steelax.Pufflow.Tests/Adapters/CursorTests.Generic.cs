using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Tests.Adapters;

public static partial class CursorTests
{
    public sealed class Generic
    {
        [Fact]
        public void Instance_ExposesUnderlyingConsumator()
        {
            var source = new NotifiedChannel<int>(1).GetReader();
            var cursor = new Cursor<int, NotifiedChannel<int>.ChannelReader>(source);

            Assert.Same(source, cursor.GetPinnableReference());
        }

        [Fact]
        public void PeekAck_WorksOverConcreteConsumatorType()
        {
            var channel = new NotifiedChannel<int>(2);
            var writer = channel.GetWriter();
            var cursor = new Cursor<int, NotifiedChannel<int>.ChannelReader>(channel.GetReader());

            Assert.True(writer.TryWrite(1));
            Assert.True(writer.TryWrite(2));

            Assert.True(cursor.TryPeek(out var first));
            Assert.Equal(1, first);
            cursor.Ack();
            Assert.True(cursor.TryPeek(out var second));
            Assert.Equal(2, second);
        }
    }
}
