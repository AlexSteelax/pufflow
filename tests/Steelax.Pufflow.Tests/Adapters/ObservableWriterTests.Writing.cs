using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Tests.Adapters;

public static partial class ObservableWriterTests
{
    public sealed class Writing
    {
        [Fact]
        public void WritesValuesInOrder()
        {
            var channel = new NotifiedChannel<int>(2);
            var writer = new ObservableWriter<int>(channel.GetWriter());
            var reader = channel.GetReader();

            Assert.True(writer.TryWrite(1));
            Assert.True(writer.TryWrite(2));

            Assert.True(reader.TryRead(out var first));
            Assert.Equal(1, first);
            Assert.True(reader.TryRead(out var second));
            Assert.Equal(2, second);
        }

        [Fact]
        public void RejectsWhenFull()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = new ObservableWriter<int>(channel.GetWriter());
            var reader = channel.GetReader();

            Assert.True(writer.TryWrite(1));
            Assert.False(writer.TryWrite(2));

            Assert.True(reader.TryRead(out var value));
            Assert.Equal(1, value);
        }
    }
}