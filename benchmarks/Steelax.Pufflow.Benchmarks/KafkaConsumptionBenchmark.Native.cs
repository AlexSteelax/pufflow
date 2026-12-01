using BenchmarkDotNet.Attributes;
using Confluent.Kafka;

namespace Steelax.Pufflow.Benchmarks;

public partial class KafkaConsumptionBenchmark
{
    /// <summary>
    ///     Baseline: subscribes, then a plain <see cref="IConsumer{TKey,TValue}" /> loop discarding every
    ///     message. The blocking <c>Consume</c> returns as soon as a prefetched record is available.
    /// </summary>
    [Benchmark(OperationsPerInvoke = ItemsPerInvoke)]
    public void NativeConsume()
    {
        var consumer = _consumer;
        var count = 0;

        consumer.Subscribe(_topic);

        while (count < ItemsPerInvoke)
        {
            if (consumer.Consume(CancellationToken) is not null)
                count++;
        }
    }

    /// <summary>Prepares a fresh consumer group for the native baseline (subscribed in the measured loop).</summary>
    [IterationSetup(Target = nameof(NativeConsume))]
    public void SetupNative()
    {
        // The native baseline stores offsets automatically (the idiomatic production consumer).
        _consumer = CreateConsumer(_bootstrap, NewGroupId(), autoOffsetStore: true);
    }
}
