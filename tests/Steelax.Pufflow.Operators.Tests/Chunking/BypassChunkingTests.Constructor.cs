using Steelax.Pufflow.Sdk.Test;

namespace Steelax.Pufflow.Operators.Tests.Chunking;

public static partial class BypassChunkingTests
{
    /// <summary>Operator configuration validation (checked at the fluent terminal).</summary>
    public sealed class Constructor
    {
        [Fact]
        public void NonPositiveSize_Throws()
        {
            var flow = new FlowSource();

            Assert.Throws<ArgumentOutOfRangeException>(() =>
                flow.On([1]).EmitAsyncConsumator().Chunking().With(TimeSpan.FromSeconds(1)).Use(0));
            Assert.Throws<ArgumentOutOfRangeException>(() =>
                flow.On([1]).EmitAsyncConsumator().Chunking().With(TimeSpan.FromSeconds(1)).Use(-1));
        }

        [Fact]
        public void NonPositiveLinger_Throws()
        {
            var flow = new FlowSource();

            Assert.Throws<ArgumentOutOfRangeException>(() =>
                flow.On([1]).EmitAsyncConsumator().Chunking().With(TimeSpan.Zero).Use(3));
            Assert.Throws<ArgumentOutOfRangeException>(() =>
                flow.On([1]).EmitAsyncConsumator().Chunking().With(TimeSpan.FromMilliseconds(-1)).Use(3));
        }
    }
}
