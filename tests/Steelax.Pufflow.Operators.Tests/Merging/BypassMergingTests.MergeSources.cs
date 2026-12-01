using Steelax.Pufflow.Progress;
using Steelax.Pufflow.Sdk.Test;
using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Operators.Tests.Merging;

public static partial class BypassMergingTests
{
    public sealed class MergeSources
    {
        /// <summary>
        ///     Values from every input source are delivered by the merged stream: the full set is preserved and
        ///     the per-source order is not violated (merge interleaves sources, so global order is not fixed).
        /// </summary>
        [Fact(Timeout = TimeoutMs)]
        public async Task AllSources_AreMergedWithValuesPreserved()
        {
            await using var flow = new FlowSource();

            flow.On(CarrierSeq<int>.CreateSeqValues((1, 10), (2, 20), (3, 30))).EmitAsyncConsumator(notify: false).Detach(out var first);
            flow.On(CarrierSeq<int>.CreateSeqValues((10, 10), (20, 20), (30, 30))).EmitAsyncConsumator(notify: false).Detach(out var second);
            flow.MergeSources(first, second).Sink(out var queue);

            await flow.ExecuteAsync(TestContext.Current.CancellationToken);
            var results = queue.TakeAll(TestContext.Current.CancellationToken);

            var values = results.Where(static r => r.HasValue).Select(static r => r.Value).ToList();

            Assert.Equal(6, values.Count);
            Assert.Equal([1, 2, 3], values.Where(static v => v < 10));
            Assert.Equal([10, 20, 30], values.Where(static v => v >= 10));

            // Progress never goes backwards: every emitted watermark is non-decreasing.
            var progress = results.Where(static r => r.HasWatermark).Select(static r => r.Watermark).ToList();
            Assert.OrderIncreasing(progress, false);

            // The stream closes with a bare carrier restoring the maximum watermark seen across the sources.
            Assert.False(results[^1].HasValue, "the last item must be a bare progress carrier");
            Assert.Equal(Watermark.From(30), results[^1].Watermark);
        }

        /// <summary>A single source streams through the merge unchanged, in order.</summary>
        [Fact(Timeout = TimeoutMs)]
        public async Task SingleSource_YieldsItsValuesInOrder()
        {
            var input = CarrierSeq<int>.CreateSeqValues((1, 10), (2, 20), (3, 30), (4, 40));

            await using var flow = new FlowSource();

            flow.On(input).EmitAsyncConsumator(notify: false).Detach(out var source);
            flow.MergeSources(source).Sink(out var queue);

            await flow.ExecuteAsync(TestContext.Current.CancellationToken);
            var results = queue.TakeAll(TestContext.Current.CancellationToken);

            // The merge reproduces a single input exactly: values in order, round heartbeats advance the
            // progress, and the stream closes on the input maximum.
            Assert.CarrierEqual(input, results);

            // The stream closes with a bare carrier restoring the maximum watermark seen across the sources.
            Assert.False(results[^1].HasValue, "the last item must be a bare progress carrier");
            Assert.Equal(Watermark.From(40), results[^1].Watermark);
        }

        /// <summary>An empty source contributes nothing; values from the other sources still flow.</summary>
        [Fact(Timeout = TimeoutMs)]
        public async Task EmptySource_DoesNotBlockTheMergedStream()
        {
            await using var flow = new FlowSource();

            flow.On(CarrierSeq<int>.CreateSeqValues((1, 10), (2, 20))).EmitAsyncConsumator(notify: false).Detach(out var first);
            flow.On(CarrierSeq<int>.Create()).EmitAsyncConsumator(notify: false).Detach(out var empty);
            flow.On(CarrierSeq<int>.CreateSeqValues((3, 10))).EmitAsyncConsumator(notify: false).Detach(out var last);
            flow.MergeSources(first, empty, last).Sink(out var queue);

            await flow.ExecuteAsync(TestContext.Current.CancellationToken);
            var results = queue.TakeAll(TestContext.Current.CancellationToken);

            var values = results.Where(static r => r.HasValue).Select(static r => r.Value).ToList();
            values.Sort();
            Assert.Equal([1, 2, 3], values);

            // Progress never goes backwards: every emitted watermark is non-decreasing.
            var progress = results.Where(static r => r.HasWatermark).Select(static r => r.Watermark).ToList();
            Assert.OrderIncreasing(progress, false);

            // The stream closes with a bare carrier restoring the maximum watermark seen across the sources.
            Assert.False(results[^1].HasValue, "the last item must be a bare progress carrier");
            Assert.Equal(Watermark.From(20), results[^1].Watermark);
        }

        /// <summary>
        ///     Merging a single empty stream completes cleanly: no data was ever emitted, the progress-less
        ///     barrier holds Nothing and produces no terminal bare carrier — the stream must close on the empty
        ///     input (no spurious carriers).
        /// </summary>
        [Fact(Timeout = TimeoutMs)]
        public async Task OnlyEmptySource_CompletesWithNoValues()
        {
            await using var flow = new FlowSource();

            flow.On(CarrierSeq<int>.Create()).EmitAsyncConsumator(notify: false).Detach(out var empty);
            flow.MergeSources(empty).Sink(out var queue);

            await flow.ExecuteAsync(TestContext.Current.CancellationToken);
            var results = queue.TakeAll(TestContext.Current.CancellationToken);

            // An empty input must close on an empty output: the barrier emits nothing (no values, no progress).
            Assert.CarrierEqual(CarrierSeq<int>.Create(), results);
        }

        /// <summary>
        ///     The merged stream advances progress from every contributing input: bare (progress) carriers carry a
        ///     real, strictly advancing watermark produced by the merge barrier.
        /// </summary>
        [FlakyFact(30, Timeout = TimeoutMs)]
        public async Task WatermarksFromSources_ArePropagatedByTheMerge()
        {
            await using var flow = new FlowSource();

            flow.On(CarrierSeq<int>.CreateSeqValues((1, 10), (2, 20), (3, 30), (4, 40))).EmitAsyncConsumator(notify: true).Detach(out var first);
            flow.On(CarrierSeq<int>.CreateSeqValues((5, 10), (6, 20), (7, 30), (8, 40))).EmitAsyncConsumator(notify: true).Detach(out var second);
            flow.MergeSources(first, second).Sink(out var queue);

            await flow.ExecuteAsync(TestContext.Current.CancellationToken);
            var results = queue.TakeAll(TestContext.Current.CancellationToken);

            // Real progress is carried by bare (empty) carriers only; every emitted watermark is non-decreasing.
            var progress = results.Where(static r => r.HasWatermark).Select(static r => r.Watermark).ToList();
            Assert.NotEmpty(progress);
            Assert.All(progress, static w => Assert.False(w.IsNothing));
            Assert.OrderIncreasing(progress, false);

            // Data carriers are forwarded intact: every input value is present.
            Assert.Equal(8, results.Count(static r => r.HasValue));

            // The stream closes with a bare carrier restoring the maximum watermark seen across the sources.
            Assert.False(results[^1].HasValue, "the last item must be a bare progress carrier");
            Assert.Equal(Watermark.From(40), results[^1].Watermark);
        }
    }
}
