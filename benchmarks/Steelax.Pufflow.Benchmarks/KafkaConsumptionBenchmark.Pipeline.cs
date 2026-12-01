using BenchmarkDotNet.Attributes;
using Confluent.Kafka;
using Steelax.Pufflow.Common;
using Steelax.Pufflow.Operators;
using Steelax.Pufflow.Operators.Kafka;
using Steelax.Pufflow.Progress;
using Steelax.Pufflow.Sdk.Test;

namespace Steelax.Pufflow.Benchmarks;

public partial class KafkaConsumptionBenchmark
{
    /// <summary>
    ///     Pipeline: <c>KafkaSource → Buffering → Detach</c>, pulled with the same loop as a real consumer.
    ///     The reader confirms progress per record (<see cref="WatermarkTracker.SetProgress" />), so the source
    ///     flushes confirmed windows and stores offsets — the worst case for the pipeline. Only record-carrying
    ///     carriers are counted; bare progress carriers are skipped.
    /// </summary>
    [Benchmark(OperationsPerInvoke = ItemsPerInvoke)]
    public async Task PipelineConsume()
    {
        var reader = _reader;
        var tracker = _tracker;
        var count = 0;

        _consumer.Subscribe(_topic);

        while (count < ItemsPerInvoke)
        {
            if (reader.TryRead(out var item))
            {
                if (item.HasValue)
                {
                    tracker.SetProgress(item.Watermark);
                    count++;
                }

                continue;
            }

            if (!await reader.WaitToReadAsync())
                break;
        }
    }

    /// <summary>Builds the pipeline and starts it in the background (subscribed in the measured loop).</summary>
    [IterationSetup(Target = nameof(PipelineConsume))]
    public void SetupPipeline()
    {
        // The Kafka source stores offsets explicitly, so its consumer must keep auto-store off.
        _consumer = CreateConsumer(_bootstrap, NewGroupId(), autoOffsetStore: false);

        _cts = new CancellationTokenSource();
        _tracker = WatermarkTracker.Create(WatermarkTrackerConcurrency.None);
        _flow = new FlowSource();
        _flow
            .OnKafkaSource(Options)
            .Watch(_tracker)
            .Use(_consumer)
            .Buffering(BufferCapacity)
            .Detach(out _reader);

        // The Kafka source is an infinite push source — run it in the background and let the iteration
        // cleanup cancel it once the measured pull loop has seen all the records.
        _runTask = _flow.ExecuteAsync(_cts.Token);
    }
}
