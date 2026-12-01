using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Tests.Adapters;

public static partial class ObservableWriterTests
{
    public sealed class Completion
    {
        [Fact]
        public void TryComplete_CompletesTarget()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = new ObservableWriter<int>(channel.GetWriter());

            Assert.True(writer.TryComplete());
            Assert.Throws<InvalidOperationException>(() => writer.TryWrite(1));
        }

        [Fact]
        public void TryComplete_ReportsDone_WhenAlreadyCompleted()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = new ObservableWriter<int>(channel.GetWriter());

            Assert.True(writer.TryComplete());
            Assert.True(writer.TryComplete());
        }

        [Fact]
        public void TryComplete_WithException_FaultsTarget()
        {
            var channel = new NotifiedChannel<int>(1);
            var writer = new ObservableWriter<int>(channel.GetWriter());
            var reader = channel.GetReader();

            var ex = new InvalidOperationException("boom");
            Assert.True(writer.TryComplete(ex));

            // The fault surfaces through the read side; writes after completion are rejected.
            Assert.Throws<InvalidOperationException>(() => reader.TryRead(out _));
            Assert.Throws<InvalidOperationException>(() => writer.TryWrite(1));
        }
    }
}