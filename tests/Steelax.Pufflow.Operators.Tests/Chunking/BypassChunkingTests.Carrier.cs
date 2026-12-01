using Steelax.Pufflow.Operators.Chunking;
using Steelax.Pufflow.Progress;
using Steelax.Pufflow.Sdk.Test;
using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Operators.Tests.Chunking;

public static partial class BypassChunkingTests
{
    /// <summary>Carrier chunking: the chunk is wrapped with the maximum watermark of its window.</summary>
    public sealed class Carrier
    {
        private static async Task<IReadOnlyList<Carrier<Chunk<int>>>> RunAsync(
            IEnumerable<Carrier<int>> input,
            int size,
            TimeSpan linger,
            FlowSource flow,
            CancellationToken cancellationToken)
        {
            flow
                .On(input).EmitAsyncConsumator()
                .Chunking().With(linger).Use(size)
                .Sink(out var queue);

            await flow.ExecuteAsync(cancellationToken);

            return queue.TakeAll(cancellationToken);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task DataWindow_CarriesChunkOfRawValues_AndMaxWatermark()
        {
            // The bare progress item does not occupy the chunk buffer but raises the window watermark.
            var input = CarrierSeq<int>.Create()
                .Item(1, 10)
                .Bare(30)
                .Item(2, 20)
                .Item(3, 40);

            await using var flow = new FlowSource();
            var windows = await RunAsync(input, size: 3, TimeSpan.FromMinutes(1), flow, TestContext.Current.CancellationToken);

            var window = Assert.Single(windows);
            Assert.True(window.HasValue);
            Assert.Equal([1, 2, 3], window.Value.Span.ToArray());
            Assert.Equal(Watermark.From(40), window.Watermark);
            window.Value.Dispose();
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task BareOnlyStream_Closes_WithEmptyCarrierProgressWatermark()
        {
            // A stream of only progress items has no data to chunk; at the end it emits a single empty
            // carrier so the maximum progress watermark moves forward.
            var input = CarrierSeq<int>.Create().Bare(50).Bare(60);

            await using var flow = new FlowSource();
            var windows = await RunAsync(input, size: 2, TimeSpan.FromMinutes(1), flow, TestContext.Current.CancellationToken);

            var window = Assert.Single(windows);
            Assert.False(window.HasValue);
            Assert.Equal(Watermark.From(60), window.Watermark);
        }
    }
}
