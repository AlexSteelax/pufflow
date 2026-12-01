using Steelax.Pufflow.Sdk.Test;
using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Operators.Tests.Chunking;

public static partial class BypassChunkingTests
{
    /// <summary>Fault propagation: a source fault surfaces as a pipeline fault.</summary>
    public sealed class Faults
    {
        [Fact(Timeout = TimeoutMs)]
        public async Task FaultedSource_SurfacesAsPipelineFault()
        {
            var ex = new InvalidOperationException("source error");

            await using var flow = new FlowSource();
            var seq = new ManualSeq<int>(capacity: 16, hold: false, TestContext.Current.CancellationToken);

            flow
                .On(seq.ReadAllAsync()).EmitAsyncConsumator()
                .Chunking().With(TimeSpan.FromSeconds(1)).Use(10)
                .Sink(out var queue);

            var runTask = flow.ExecuteAsync(TestContext.Current.CancellationToken);

            await seq.EnqueueAsync(1);
            seq.Complete(ex);

            var thrown = await Assert.ThrowsAsync<AggregateException>(() => runTask);
            Assert.Contains(ex, thrown.InnerExceptions);

            // Delivery-first semantics: a value already buffered is handed off as a partial chunk and only
            // then the fault surfaces on the next read. A value not yet drained when the fault latches is
            // lost with it. Either way at most the single buffered value can reach the sink.
            Assert.True(queue.TakeAll(TestContext.Current.CancellationToken).Count <= 1);
        }
    }
}
