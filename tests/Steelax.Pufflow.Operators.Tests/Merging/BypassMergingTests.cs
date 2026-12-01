using Steelax.Pufflow.Abstractions;
using Steelax.Pufflow.Progress;
using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Operators.Tests.Merging;

/// <summary>
///     Black-box tests for the merge of several pull sources (backed by <c>BypassMerging</c>): several
///     independent streams are built on a single flow, terminated with <c>Detach</c> to obtain their
///     <see cref="IAsyncConsumator{T}" /> side, and then combined with <c>MergeSources</c>. The merged
///     stream is observed through a sink reader.
/// </summary>
/// <remarks>
///     Sources emit <see cref="Carrier{T}" /> items with real watermarks — the barrier that merge is built on
///     collects round watermarks from the inputs, so progress-less (<see cref="Watermark.Nothing" />) inputs
///     cannot advance it. This mirrors the real usage (Kafka) where every emitted carrier carries a watermark.
/// </remarks>
public static partial class BypassMergingTests
{
    private const int TimeoutMs = 2_000;
    
    /// <summary>Sends carriers to the source on demand, with a yield between batches.</summary>
    private static async Task PushAsync(
        ManualSeq<int> seq,
        IEnumerable<int> values,
        int stepMs,
        CancellationToken cancellationToken)
    {
        foreach (var value in values)
        {
            await Task.Delay(stepMs, cancellationToken);
            await seq.EnqueueAsync(value);
        }
    }
}