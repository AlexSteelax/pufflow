using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Tests.Adapters;

public static partial class ObservableReaderTests
{
    public sealed class Reading
    {
        [Fact]
        public void ReadsValuesInOrder()
        {
            var channel = new NotifiedChannel<int>(2);
            var writer = channel.GetWriter();
            var reader = new ObservableReader<int>(channel.GetReader());

            Assert.True(writer.TryWrite(1));
            Assert.True(writer.TryWrite(2));

            Assert.True(reader.TryRead(out var first));
            Assert.Equal(1, first);
            Assert.True(reader.TryRead(out var second));
            Assert.Equal(2, second);
        }

        [Fact]
        public void EmptySource_ReturnsFalse()
        {
            var channel = new NotifiedChannel<int>(1);
            var reader = new ObservableReader<int>(channel.GetReader());

            Assert.False(reader.TryRead(out _));
        }
    }
}