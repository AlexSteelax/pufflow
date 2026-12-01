using Steelax.Pufflow.Operators.Chunking;
using Steelax.Pufflow.Progress;
using Steelax.Pufflow.Sdk.Test;
using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Operators.Tests.Chunking;

public static partial class BypassChunkingTests
{
    /// <summary>Count-driven flush: chunks are handed off as soon as they reach the requested size.</summary>
    public sealed class CountChunking
    {
        private static async Task<IReadOnlyList<Carrier<Chunk<int>>>> RunAsync(
            FlowSource flow,
            int size,
            TimeSpan linger,
            ManualSeq<int> seq,
            CancellationToken cancellationToken)
        {
            flow
                .On(seq.ReadAllAsync()).EmitAsyncConsumator()
                .Chunking().With(linger).Use(size)
                .Sink(out var queue);

            await flow.ExecuteAsync(cancellationToken);

            return queue.TakeAll(cancellationToken);
        }

        private static async Task FeedAsync(ManualSeq<int> seq, CancellationToken cancellationToken, params int[] items)
        {
            foreach (var item in items)
                await seq.EnqueueAsync(item);

            seq.Complete();
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task FillsBySize_FlushesTrailingOnEof()
        {
            await using var flow = new FlowSource();
            var seq = new ManualSeq<int>(capacity: 16, hold: true, TestContext.Current.CancellationToken);

            var runTask = RunAsync(flow, size: 2, TimeSpan.FromSeconds(5), seq, TestContext.Current.CancellationToken);

            await FeedAsync(seq, TestContext.Current.CancellationToken, 1, 2, 3, 4, 5);

            var windows = await runTask;

            // Three chunks: [1,2], [3,4] by count, [5] trailing at EOF.
            Assert.Equal(3, windows.Count);
            Assert.CarrierEqual(seq.Snapshot(), windows.ToFlat());
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task ExactFill_FlushesImmediately()
        {
            await using var flow = new FlowSource();
            var seq = new ManualSeq<int>(capacity: 16, hold: true, TestContext.Current.CancellationToken);

            var runTask = RunAsync(flow, size: 3, TimeSpan.FromSeconds(5), seq, TestContext.Current.CancellationToken);

            await FeedAsync(seq, TestContext.Current.CancellationToken, 1, 2, 3);

            var windows = await runTask;

            Assert.Single(windows);
            Assert.CarrierEqual(seq.Snapshot(), windows.ToFlat());
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task EmptySource_YieldsNoChunks()
        {
            await using var flow = new FlowSource();
            var seq = new ManualSeq<int>(capacity: 16, hold: true, TestContext.Current.CancellationToken);

            var runTask = RunAsync(flow, size: 3, TimeSpan.FromSeconds(5), seq, TestContext.Current.CancellationToken);

            seq.Complete();

            var windows = await runTask;

            Assert.Empty(windows);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task FastSource_FillsByCount_BeforeLinger()
        {
            // A fast source fills chunks by count long before the linger could fire.
            await using var flow = new FlowSource();
            var seq = new ManualSeq<int>(capacity: 16, hold: true, TestContext.Current.CancellationToken);

            var runTask = RunAsync(flow, size: 3, TimeSpan.FromSeconds(5), seq, TestContext.Current.CancellationToken);

            await FeedAsync(seq, TestContext.Current.CancellationToken, 1, 2, 3, 4, 5, 6);

            var windows = await runTask;

            Assert.Equal(2, windows.Count);
            Assert.CarrierEqual(seq.Snapshot(), windows.ToFlat());
        }
    }
}
