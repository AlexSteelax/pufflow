using Steelax.Pufflow.Operators.Chunking;
using Steelax.Pufflow.Progress;
using Steelax.Pufflow.Sdk.Test;
using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Operators.Tests.Chunking;

public static partial class BypassChunkingTests
{
    /// <summary>Linger-driven flush: partial chunks are handed off after a period of inactivity.</summary>
    public sealed class Linger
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

        private static async Task FillDelayedAsync(ManualSeq<int> seq, int gapMs, CancellationToken cancellationToken, params int[] items)
        {
            foreach (var item in items)
            {
                await seq.EnqueueAsync(item);
                await Task.Delay(gapMs, cancellationToken);
            }
        }

        private static async Task FillSegmentedAsync(ManualSeq<int> seq, CancellationToken cancellationToken, params (int[] Segment, int GapMs)[] segments)
        {
            foreach (var (segment, gap) in segments)
            {
                foreach (var item in segment)
                    await seq.EnqueueAsync(item);

                if (gap > 0)
                    await Task.Delay(gap, cancellationToken);
            }
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task PartialChunk_FlushedAfterLinger()
        {
            await using var flow = new FlowSource();
            var seq = new ManualSeq<int>(capacity: 16, hold: true, TestContext.Current.CancellationToken);

            var runTask = RunAsync(flow, size: 100, TimeSpan.FromMilliseconds(30), seq, TestContext.Current.CancellationToken);

            await FillDelayedAsync(seq, gapMs: 120, TestContext.Current.CancellationToken, 1, 2, 3);
            seq.Complete();

            var windows = await runTask;

            // The 30ms linger fires during each 120ms idle gap → every item is delivered, flushed on its own.
            Assert.CarrierEqual(seq.Snapshot(), windows.ToFlat());
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task LingerFlush_ThenCountFlush_ContinuesOnFreshChunk()
        {
            await using var flow = new FlowSource();
            var seq = new ManualSeq<int>(capacity: 16, hold: true, TestContext.Current.CancellationToken);

            var runTask = RunAsync(flow, size: 2, TimeSpan.FromMilliseconds(30), seq, TestContext.Current.CancellationToken);

            await FillSegmentedAsync(seq, TestContext.Current.CancellationToken, ([1], 120), ([2, 3], 0));
            seq.Complete();

            var windows = await runTask;

            // [1] is flushed by linger while the source is idle; the fresh chunk accumulates 2 and 3 and
            // is flushed by the count trigger — all values arrive in order.
            Assert.CarrierEqual(seq.Snapshot(), windows.ToFlat());
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task ItemsWithinWindow_AccumulateIntoOneChunk()
        {
            await using var flow = new FlowSource();
            var seq = new ManualSeq<int>(capacity: 16, hold: true, TestContext.Current.CancellationToken);

            var runTask = RunAsync(flow, size: 10, TimeSpan.FromMilliseconds(30), seq, TestContext.Current.CancellationToken);

            await FillSegmentedAsync(seq, TestContext.Current.CancellationToken, ([1, 2], 120), ([3], 0));
            seq.Complete();

            var windows = await runTask;

            // Items arriving inside the linger window accumulate into a single chunk: the window starts on
            // the first element of the chunk, not on every element.
            Assert.CarrierEqual(seq.Snapshot(), windows.ToFlat());
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task CountAndLinger_AlternateWithinSingleStream()
        {
            await using var flow = new FlowSource();
            var seq = new ManualSeq<int>(capacity: 16, hold: true, TestContext.Current.CancellationToken);

            var runTask = RunAsync(flow, size: 2, TimeSpan.FromMilliseconds(30), seq, TestContext.Current.CancellationToken);

            await FillSegmentedAsync(seq, TestContext.Current.CancellationToken, ([1, 2], 0), ([3], 120), ([4, 5], 0));
            seq.Complete();

            var windows = await runTask;

            // [1,2] flushed by count → [3] partial flushed by linger → [4,5] flushed by count.
            Assert.CarrierEqual(seq.Snapshot(), windows.ToFlat());
        }

        [Fact(Timeout = 10_000)]
        public async Task WriterWithSpinDelay_FlushesPartialChunksByLinger()
        {
            // A slow writer keeps chunks below capacity: the linger timer must flush partial chunks rather
            // than waiting for full ones.
            const int chunkSize = 8;
            const int items = 64;

            await using var flow = new FlowSource();
            var seq = new ManualSeq<int>(capacity: 32, hold: true, TestContext.Current.CancellationToken);

            var runTask = RunAsync(flow, size: chunkSize, TimeSpan.FromMilliseconds(20), seq, TestContext.Current.CancellationToken);

            for (var i = 0; i < items; i++)
            {
                await seq.EnqueueAsync(i);
                await Task.Delay(5, TestContext.Current.CancellationToken);
            }

            seq.Complete();

            var windows = await runTask;

            // The linger trigger fired: at least one chunk is shorter than the requested size.
            Assert.True(windows.Count > items / chunkSize);
            Assert.Contains(windows, static w => w is { HasValue: true, Value.Span.Length: < chunkSize });

            // All elements are delivered in order.
            Assert.CarrierEqual(seq.Snapshot(), windows.ToFlat());
        }
    }
}
