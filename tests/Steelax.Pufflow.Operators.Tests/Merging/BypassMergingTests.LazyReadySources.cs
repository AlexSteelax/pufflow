using Steelax.Pufflow.Sdk.Test;
using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Operators.Tests.Merging;

/// <summary>
///     Regression tests for the ready-bit re-arming inside <c>BypassMerging</c>. A source consumed through
///     <c>TryPendingGet</c> after it signalled readiness consumes its ready bit; without an explicit re-arm the
///     input becomes invisible to the round-robin sweep when its index sits ahead of the current
///     <c>_globalIdx</c> (or when the sweep has already passed it), which can strand a live source and hang the
///     very next pass. These tests feed sources lazily through a push-side writer so readiness arrives
///     asynchronously — exactly the path that exercises <c>TryPendingGet</c>.
/// </summary>
public static partial class BypassMergingTests
{
    public sealed class LazyReadySources
    {
        /// <summary>
        ///     Two lazily-fed sources where reads alternate: readiness for one source can arrive while the other
        ///     is mid-sweep, so the ready bit of the prefetched source is consumed and must be re-armed, otherwise
        ///     the merge hangs waiting for values that have already been pushed.
        /// </summary>
        [Theory]
        [InlineData(1, 2)]
        [InlineData(2, 1)]
        [InlineData(1, 3)]
        [InlineData(3, 1)]
        public async Task AlternatingPush_DoesNotStrandReadySources(int firstBatch, int secondBatch)
        {
            await using var flow = new FlowSource();
            var seqA = new ManualSeq<int>(capacity: 16, hold: true, TestContext.Current.CancellationToken);
            var seqB = new ManualSeq<int>(capacity: 16, hold: true, TestContext.Current.CancellationToken);

            flow.On(seqA.ReadAllAsync()).EmitAsyncConsumator(notify: false).Detach(out var sourceA);
            flow.On(seqB.ReadAllAsync()).EmitAsyncConsumator(notify: false).Detach(out var sourceB);
            flow.MergeSources(sourceA, sourceB).Sink(out var queue);

            // Start before writing: a bounded source must not be written before the pipeline consumes it.
            var runTask = flow.ExecuteAsync(TestContext.Current.CancellationToken);

            // Prefill one batch to kick off the loop, then feed the rest lazily on both sides.
            await seqA.EnqueueAsync(firstBatch);
            await seqB.EnqueueAsync(secondBatch);

            var pushA = PushAsync(seqA, [firstBatch + 10, firstBatch + 20], 20, TestContext.Current.CancellationToken);
            var pushB = PushAsync(seqB, [secondBatch + 10, secondBatch + 20], 20, TestContext.Current.CancellationToken);

            await Task.WhenAll(pushA, pushB);

            seqA.Complete();
            seqB.Complete();

            await runTask.WaitAsync(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken);

            var values = queue.TakeAll(TestContext.Current.CancellationToken)
                .Where(static r => r.HasValue)
                .Select(static r => r.Value)
                .ToList();

            values.Sort();
            var expected = new List<int>([firstBatch, firstBatch + 10, firstBatch + 20, secondBatch, secondBatch + 10, secondBatch + 20]);
            expected.Sort();
            Assert.Equal(expected, values);
        }

        /// <summary>
        ///     A single lazily-fed source: after the initial values are drained, repeatable reads (round-robin)
        ///     keep finding new batches pushed on demand. Without re-arming readiness this would stall after
        ///     the first drained batch.
        /// </summary>
        [Fact(Timeout = TimeoutMs)]
        public async Task SingleLazySource_RepeatedBatches_AreAllDelivered()
        {
            await using var flow = new FlowSource();
            var seq = new ManualSeq<int>(capacity: 16, hold: true, TestContext.Current.CancellationToken);

            flow.On(seq.ReadAllAsync()).EmitAsyncConsumator(notify: false).Detach(out var source);
            flow.MergeSources(source).Sink(out var queue);

            // Start before writing: a bounded source must not be written before the pipeline consumes it.
            var runTask = flow.ExecuteAsync(TestContext.Current.CancellationToken);

            const int total = 5;

            // The first value kicks off the loop, the rest arrive on demand with growing gaps.
            await seq.EnqueueAsync(0);

            for (var i = 1; i < total; i++)
            {
                await Task.Delay(i * 30, TestContext.Current.CancellationToken);
                await seq.EnqueueAsync(i);
            }

            seq.Complete();

            await runTask.WaitAsync(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken);

            var values = queue.TakeAll(TestContext.Current.CancellationToken)
                .Where(static r => r.HasValue)
                .Select(static r => r.Value)
                .ToList();

            values.Sort();
            Assert.Equal(Enumerable.Range(0, total), values);
        }
    }
}
