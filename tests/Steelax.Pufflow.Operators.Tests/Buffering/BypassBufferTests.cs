using Steelax.Pufflow.Progress;
using Steelax.Pufflow.Sdk.Test;
using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Operators.Tests.Buffering;

/// <summary>
///     Unit tests for the <c>Buffering(capacity)</c> operator (backed by the ctor-based
///     <see cref="BypassBufferAProdToACons{T}" /> / <see cref="BypassBufferProdToACons{T}" /> composite
///     blocks): a push source feeds the operator and the resulting pull stream is observed downstream over
///     the SDK sink queue.
/// </summary>
public static partial class BypassBufferTests
{
    private const int TimeoutMs = 1_000;

    private static async Task<List<int>> RunAsync(IEnumerable<int> input, int capacity, FlowSource flow, CancellationToken cancellationToken)
    {
        flow
            .On(input).EmitAsyncProducator()
            .Buffering(capacity)
            .Sink(out var queue);

        await flow.ExecuteAsync(cancellationToken);

        return queue.TakeAll(cancellationToken).ToList();
    }
    
    /// <summary>Builds a carrier push pipeline through <c>Buffering(capacity)</c>, returning the flow, the manual source and the sink queue.</summary>
    private static (FlowSource Flow, ManualSeq<int> Source, ReadOnlyQueue<Carrier<int>> Queue) BuildPipeline(int capacity, bool hold, CancellationToken cancellationToken)
    {
        var flow = new FlowSource();
        var seq = new ManualSeq<int>(capacity, hold, cancellationToken);

        flow
            .On(seq.ReadAllAsync()).EmitAsyncProducator()
            .Buffering(capacity)
            .Sink(out var queue);

        return (flow, seq, queue);
    }

    private static async Task<List<int>> CollectAsync(int capacity, IEnumerable<int> initial)
    {
        var (flow, seq, queue) = BuildPipeline(capacity, hold: false, TestContext.Current.CancellationToken);

        // Start the pipeline, then drive the bounded channel directly: EnqueueAsync backpressures against the
        // running flow, and a hang would surface through the cancellation token.
        var runTask = flow.ExecuteAsync(TestContext.Current.CancellationToken);

        foreach (var item in initial)
            await seq.EnqueueAsync(item);

        seq.Complete();

        await runTask;

        return queue.TakeAll(TestContext.Current.CancellationToken).Select(static c => c.Value).ToList();
    }
}
