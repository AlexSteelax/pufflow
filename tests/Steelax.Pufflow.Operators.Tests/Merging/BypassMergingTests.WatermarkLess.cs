using Steelax.Pufflow.Progress;
using Steelax.Pufflow.Sdk.Test;
using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Operators.Tests.Merging;

/// <summary>
///     Regression tests for <c>MergeSources</c> fed with carriers that carry no watermark
///     (<see cref="Watermark.Nothing" />). The merge barrier (<c>WatermarkBarrier</c>) only advances when every
///     source has reported a real watermark in the current round, so watermark-less inputs have no progress to
///     promote and the merged stream completes without a terminal (bare) carrier.
/// </summary>
/// <remarks>
///     Each test wires one or several <see cref="Watermark.Nothing" /> sources into
///     <c>MergeSources</c> and expects the stream to complete: values flow through, and the pipeline finishes
///     with no bare progress marker. The empty-source scenarios used to expose a <c>WatermarkBarrier</c>
///     double-complete; the re-completion path was fixed in <c>BypassMerging.TryPendingGet</c>.
/// </remarks>
public static partial class BypassMergingTests
{
    public sealed class WatermarkLessSources
    {
        /// <summary>
        ///     A single source whose carriers carry no watermark must still stream its values through the merge
        ///     and reach end-of-stream (no final round watermark is expected — progress-less input has no progress
        ///     to report, but the stream must not hang).
        /// </summary>
        [Fact(Timeout = TimeoutMs)]
        public async Task SingleSource_WithNothingWatermarks_Completes()
        {
            var input = CarrierSeq<int>.CreateSeqValues([1, 2, 3]);

            await using var flow = new FlowSource();

            flow.On(input).EmitAsyncConsumator(notify: false).Detach(out var source);
            flow.MergeSources(source).Sink(out var queue);

            await flow.ExecuteAsync(TestContext.Current.CancellationToken);
            var results = queue.TakeAll(TestContext.Current.CancellationToken);

            // Values stream through; a watermark-less input has no progress to promote, so the merged stream
            // closes with no real progress claim (the barrier holds Nothing).
            Assert.CarrierEqual(input, results);
        }

        /// <summary>
        ///     Values from all watermark-less sources must be merged and the stream must complete — no input
        ///     carries progress, yet the merge should not stall waiting for a round that never fills.
        /// </summary>
        [Fact(Timeout = TimeoutMs)]
        public async Task MultipleSources_WithNothingWatermarks_Complete()
        {
            await using var flow = new FlowSource();

            flow.On(CarrierSeq<int>.CreateSeqValues([1, 2])).EmitAsyncConsumator(notify: false).Detach(out var first);
            flow.On(CarrierSeq<int>.CreateSeqValues([3, 4])).EmitAsyncConsumator(notify: false).Detach(out var second);
            flow.MergeSources(first, second).Sink(out var queue);

            await flow.ExecuteAsync(TestContext.Current.CancellationToken);
            var results = queue.TakeAll(TestContext.Current.CancellationToken);

            var values = results.Where(static r => r.HasValue).Select(static r => r.Value).ToList();
            values.Sort();
            Assert.Equal([1, 2, 3, 4], values);

            // No watermark-less progress exists to promote: the barrier holds Nothing, so no bare carrier
            // is emitted and the last transmitted watermark is still Nothing.
            Assert.True(results[^1].Watermark.IsNothing, "the final watermark must be Nothing");
        }

        /// <summary>
        ///     A mix of a watermark-less source and a watered source must not hang: the watered input advances
        ///     the barrier, the watermark-less one contributes only values, and the stream completes.
        /// </summary>
        [Fact(Timeout = TimeoutMs)]
        public async Task MixedSource_WithAndWithoutWatermarks_Completes()
        {
            await using var flow = new FlowSource();

            flow.On(CarrierSeq<int>.CreateSeqValues([1, 2])).EmitAsyncConsumator(notify: false).Detach(out var plain);
            flow.On(CarrierSeq<int>.CreateSeqValues((3, 10), (4, 20))).EmitAsyncConsumator(notify: false).Detach(out var watered);
            flow.MergeSources(plain, watered).Sink(out var queue);

            await flow.ExecuteAsync(TestContext.Current.CancellationToken);
            var results = queue.TakeAll(TestContext.Current.CancellationToken);

            var values = results.Where(static r => r.HasValue).Select(static r => r.Value).ToList();
            values.Sort();
            Assert.Equal([1, 2, 3, 4], values);

            // The watered source's progress is preserved even though a sibling carries none.
            var progress = results.Where(static r => r.HasWatermark).Select(static r => r.Watermark).ToList();
            Assert.NotEmpty(progress);

            // The stream closes with a bare carrier restoring the maximum watermark seen across the sources.
            Assert.False(results[^1].HasValue, "the last item must be a bare progress carrier");
            Assert.Equal(Watermark.From(20), results[^1].Watermark);
        }

        /// <summary>
        ///     An empty source among watermark-less live sources must not stall the merge: previously the bare
        ///     source never contributed a round watermark, and with no other progress the merged stream never
        ///     produced its terminal round — the pipeline hung.
        /// </summary>
        [Fact(Timeout = TimeoutMs)]
        public async Task EmptySource_AmongWatermarkLessLiveSources_Completes()
        {
            await using var flow = new FlowSource();

            flow.On(CarrierSeq<int>.CreateSeqValues([1])).EmitAsyncConsumator(notify: false).Detach(out var first);
            flow.On(new List<Carrier<int>>()).EmitAsyncConsumator(notify: false).Detach(out var empty);

            flow.MergeSources(first, empty).Sink(out var queue);

            await flow.ExecuteAsync(TestContext.Current.CancellationToken);
            var results = queue.TakeAll(TestContext.Current.CancellationToken);

            var values = results.Where(static r => r.HasValue).Select(static r => r.Value).ToList();
            values.Sort();
            Assert.Equal([1], values);

            // No watermark-less progress exists to promote: the barrier holds Nothing, so no bare carrier
            // is emitted and the last transmitted watermark is still Nothing.
            Assert.True(results[^1].Watermark.IsNothing, "the final watermark must be Nothing");
        }
    }
}
