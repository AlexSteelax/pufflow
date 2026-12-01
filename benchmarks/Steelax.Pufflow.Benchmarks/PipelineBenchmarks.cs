using BenchmarkDotNet.Attributes;
using Steelax.Pufflow.Operators;
using Steelax.Pufflow.Sdk.Test;

namespace Steelax.Pufflow.Benchmarks;

/// <summary>
///     Compares the raw pipeline overhead against the cost of adding the <c>Chunking</c> operator. Both
///     benchmarks build a fresh pipeline per iteration (the sources are single-use) over an
///     <see cref="Enumerable.Range(0, ItemsPerInvoke)" /> input emitted through the Test SDK's
///     <c>On(...).EmitAsyncConsumator()</c> source and measure only the processing time via
///     <see cref="FlowSource.ExecuteAsync" />. The sink is a discard <c>Sink()</c> (no queue) so no
///     channel read is measured.
/// </summary>
[MemoryDiagnoser]
[IterationCount(7)]
[WarmupCount(3)]
public class PipelineBenchmarks
{
    private const int ItemsPerInvoke = 50_000_000;
    private const int ChunkSize = 512;
    private static readonly TimeSpan ChunkLinger = TimeSpan.FromMilliseconds(100);

    private FlowSource _flow = null!;
    
    [BenchmarkCancellation]
    public CancellationToken CancellationToken { get; set; }

    /// <summary>Baseline: <c>source → null sink</c>, no operators. Measures the full pipeline overhead.</summary>
    [Benchmark(OperationsPerInvoke = ItemsPerInvoke)]
    public async Task Baseline()
    {
        await _flow.ExecuteAsync(CancellationToken);
    }

    /// <summary>Chunking: <c>source → Chunking → null sink</c>. Adds the chunking operator on top.</summary>
    [Benchmark(OperationsPerInvoke = ItemsPerInvoke)]
    public async Task Chunking()
    {
        await _flow.ExecuteAsync(CancellationToken);
    }

    /// <summary>Builds a fresh pipeline for the baseline benchmark (no operator).</summary>
    [IterationSetup(Target = nameof(Baseline))]
    public void SetupBaseline()
    {
        _flow = new FlowSource();
        _flow
            .On(Enumerable.Range(0, ItemsPerInvoke))
            .EmitAsyncConsumator()
            .Sink();
    }

    /// <summary>Builds a fresh pipeline for the chunking benchmark.</summary>
    [IterationSetup(Target = nameof(Chunking))]
    public void SetupChunking()
    {
        _flow = new FlowSource();
        _flow
            .On(Enumerable.Range(0, ItemsPerInvoke))
            .EmitAsyncConsumator()
            .Chunking().With(ChunkLinger).Use(ChunkSize)
            // A dedicated chunk null sink: it disposes each Chunk<T>, returning the buffer to the pool.
            // The generic null sink cannot do this without boxing a struct.
            .End(ChunkNullSink<int>.Configure());
    }

    /// <summary>Releases the pipeline (safe after the loop has already completed).</summary>
    [IterationCleanup]
    public void Cleanup()
    {
        _flow.Dispose();
    }
}
