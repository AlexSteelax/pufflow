using Steelax.Pufflow.Operators.Builders;
using Steelax.Pufflow.Operators.Warming;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators;

/// <summary>
///     Provides extension operators that attach processing stages to a dataflow source.
/// </summary>
[PublicAPI]
public static partial class OperatorExtensions
{
    extension<TValue>(Fuse<IAsyncConsumator<Carrier<TValue>>> left)
    {
        /// <summary>
        ///     Starts the fluent warming stage builder. The stream is warmed in key segments before values are
        ///     forwarded downstream, letting per-key background jobs (e.g. caching or enrichment) complete before
        ///     related values pass through. A carrier is a data element (a value to process) or an empty progress
        ///     point; the output carries either a passthrough value or an accumulated group as its payload.
        /// </summary>
        /// <param name="options">Numeric and timing configuration (concurrency, segments, budget, watchdog).</param>
        /// <returns>
        ///     A chain entry point: continue with <c>PartitionBy</c> → <c>Prefetch</c> → <c>Accumulate</c>.
        /// </returns>
        [PublicAPI]
        public WarmingBuilder<TValue> Warming(WarmOptions options) => new(left, options);

        // /// <summary>
        // ///     Starts the fluent periodic-runner stage: values pass through, while the stream's watermark is
        // ///     held back and released downstream once per interval after a periodic handler runs.
        // /// </summary>
        // /// <param name="handler">The action invoked once per interval.</param>
        // /// <returns>
        // ///     A chain entry point: finish with <c>Every(period, timeProvider?)</c>.
        // /// </returns>
        // [PublicAPI]
        // public PeriodicRunnerBuilder<TValue> PeriodicRunner(Action handler)
        // {
        //     ArgumentNullException.ThrowIfNull(handler);
        //     return new PeriodicRunnerBuilder<TValue>(left, handler);
        // }
    }
    
    /// <summary>
    ///     Merges several pull sources into a single source: the resulting stream emits the carriers of all
    ///     inputs in an interleaved order, and its watermark advances as the minimum over the sources (using a
    ///     round-based barrier) so downstream stages never outrun the slowest input.
    /// </summary>
    /// <typeparam name="T">The element type carried by the merged sources.</typeparam>
    /// <param name="flowSource">The flow source hosting the merged stage.</param>
    /// <param name="sources">The pull inputs to merge (2..32 inputs).</param>
    /// <returns>A source emitting the merged <see cref="Carrier{T}" /> stream.</returns>
    /// <remarks>
    ///     The merged source completes when <b>every</b> input has completed; the final bare-progress carrier
    ///     carries the maximum watermark seen across the sources. Inputs can be produced by any pull stage,
    ///     e.g. <c>Detach</c> from other pipelines.
    /// </remarks>
    [PublicAPI]
    public static Fuse<IAsyncConsumator<Carrier<T>>> MergeSources<T>(
        this FlowSource flowSource,
        params IAsyncConsumator<Carrier<T>>[] sources)
    {
        return flowSource.On(Merging.BypassMerging<T>.Configure(sources));
    }
    
    // extension<T>(Source<IAsyncEnumerator<T>> left)
    // {
    //     /// <summary>
    //     ///     Races each upstream wait against a timeout, emitting either the element or an
    //     ///     <see cref="AwaitTimeout" /> marker when the source is idle too long.
    //     /// </summary>
    //     /// <param name="timeout">The maximum time to wait for an element before emitting a timeout marker.</param>
    //     /// <returns>A source emitting <see cref="Unio{T, AwaitTimeout}" /> items.</returns>
    //     [PublicAPI]
    //     public Source<IAsyncEnumerator<Unio<T, AwaitTimeout>>> Timeout(TimeSpan timeout)
    //     {
    //         return left.Next(new TimeoutProcessor<T>(timeout));
    //     }
    // }
}