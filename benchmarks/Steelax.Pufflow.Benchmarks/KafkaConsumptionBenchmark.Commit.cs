using BenchmarkDotNet.Attributes;
using Confluent.Kafka;

namespace Steelax.Pufflow.Benchmarks;

public partial class KafkaConsumptionBenchmark
{
    /// <summary>
    ///     A manual-commit native baseline: consumes records and, every <see cref="CommitBatchSize" />
    ///     messages, explicitly commits the delivered offset via
    ///     <see cref="IConsumer{TKey,TValue}.Commit(System.Collections.Generic.IEnumerable{TopicPartitionOffset})" />.
    ///     The group join and the per-batch commit round trips are part of the measured time.
    /// </summary>
    [Benchmark(OperationsPerInvoke = ItemsPerInvoke)]
    public void NativeCommitConsume()
    {
        var consumer = _consumer;
        var count = 0;

        consumer.Subscribe(_topic);

        while (count < ItemsPerInvoke)
        {
            var result = consumer.Consume(CancellationToken);

            if (++count % CommitBatchSize != 0)
                continue;

            // Commit advances the consumer past the delivered record: the library applies the
            // next-to-consume offset semantics internally, so no manual offset arithmetic.
            consumer.Commit(result);
        }
    }

    /// <summary>Prepares a fresh consumer group for the manual-commit baseline (subscribed in the measured loop).</summary>
    [IterationSetup(Target = nameof(NativeCommitConsume))]
    public void SetupCommit()
    {
        // Offsets are committed manually, so auto-commit and auto-store are off.
        _consumer = CreateConsumer(_bootstrap, NewGroupId(), autoOffsetStore: false, enableAutoCommit: false);
    }
}
