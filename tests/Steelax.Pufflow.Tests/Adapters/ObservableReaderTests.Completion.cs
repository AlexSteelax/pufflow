using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Tests.Adapters;

public static partial class ObservableReaderTests
{
    public sealed class Completion
    {
        [Fact]
        public void IsCompleted_AfterSourceCompletion()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = channel.GetWriter();
            var reader = new ObservableReader<int>(channel.GetReader());

            Assert.True(writer.TryWrite(1));
            Assert.True(reader.TryRead(out var value));
            Assert.Equal(1, value);

            writer.TryComplete();

            Assert.False(reader.TryRead(out _));
            Assert.True(reader.IsCompleted);
        }

        [Fact]
        public void IsCompleted_FalseWhileDataPending()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = channel.GetWriter();
            var reader = new ObservableReader<int>(channel.GetReader());

            Assert.True(writer.TryWrite(1));

            // Data is pending and the stream is alive — completion is not signalled yet.
            Assert.False(reader.IsCompleted);

            writer.TryComplete();

            // Completing with a pending item still leaves it readable; once drained, completion latches.
            Assert.True(reader.TryRead(out var value));
            Assert.Equal(1, value);
            Assert.True(reader.IsCompleted);
        }

        [Fact]
        public void TryRead_RethrowsCompletionError()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = channel.GetWriter();
            var reader = new ObservableReader<int>(channel.GetReader());

            var ex = new InvalidOperationException("boom");
            writer.TryComplete(ex);

            // The source fault surfaces through the read path, not as a clean end-of-stream.
            Assert.Throws<InvalidOperationException>(() => reader.TryRead(out _));
        }
    }
}