using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Steelax.Pufflow.Progress;
using Steelax.Pufflow.Sdk.Test.Common;
using System.Runtime.CompilerServices;
using Xunit;

namespace Steelax.Pufflow.Operators.Kafka.Tests;

/// <summary>
///     Integration tests for <see cref="KafkaSource{TKey,TValue}" /> against a real Kafka container
///     (<see cref="Fixtures.ApplicationFixture" />). The minimal pipeline is a source and a sink; each concern
///     (consumption, idle behavior, partitioning) lives in its own partial file. A Kafka source has no natural
///     end-of-stream, so the flow is started in the background and cancelled at the end of each test; the tests
///     require Docker and are skipped by default.
/// </summary>
public static partial class IntegrationTests
{
    private static readonly KafkaSourceOptions DefaultOptions = new(TimeSpan.FromMilliseconds(100))
    {
        WindowSize = 4,
        WindowLifetime = TimeSpan.FromMilliseconds(250),
        EmergencyCapacity = 16,
        ProgressInterval = TimeSpan.FromMilliseconds(50),
        IdleDueTime = TimeSpan.FromMilliseconds(100)
    };

    /// <summary>Options with a minimal parking buffer, so sink backpressure quickly reaches Blocked mode.</summary>
    private static readonly KafkaSourceOptions BackpressureOptions = DefaultOptions with { EmergencyCapacity = 2 };

    private static string CreateTopicName([CallerMemberName] string test = "") =>
        $"pufflow-{test.ToLowerInvariant()}-{Guid.NewGuid():N}";

    /// <summary>Creates the topic if it does not exist, so the consumer never hits "Unknown topic or partition".</summary>
    private static async Task EnsureTopicAsync(string bootstrap, string topic, int partitions = 1)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrap }).Build();
        await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = partitions, ReplicationFactor = 1 }]);
    }

    /// <summary>
    ///     Produces <paramref name="count" /> messages; with <paramref name="partitions" /> &gt; 1 the messages
    ///     are spread across the partitions in a round-robin fashion.
    /// </summary>
    private static async Task ProduceAsync(string bootstrap, string topic, int count, int partitions = 1)
    {
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = bootstrap })
            .Build();

        for (var i = 0; i < count; i++)
        {
            var message = new Message<string, string> { Key = i.ToString(), Value = $"value-{i}" };

            if (partitions > 1)
                await producer.ProduceAsync(new TopicPartition(topic, new Partition(i % partitions)), message);
            else
                await producer.ProduceAsync(topic, message);
        }

        producer.Flush(TimeSpan.FromSeconds(5));
    }

    private static IConsumer<string, string> CreateConsumer(
        string bootstrap,
        string groupId,
        bool enableAutoCommit = false,
        int autoCommitIntervalMs = 5_000) =>
        new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = bootstrap,
            GroupId = groupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = enableAutoCommit,
            EnableAutoOffsetStore = false, // the source stores offsets explicitly via StoreOffset
            AutoCommitIntervalMs = autoCommitIntervalMs,
            AllowAutoCreateTopics = true
        }).Build();

    /// <summary>Collects carriers until exactly <paramref name="count" /> record-carrying items are seen.</summary>
    private static async Task<List<Carrier<ConsumeResult<string, string>>>> CollectExactlyAsync(
        ReadOnlyQueue<Carrier<ConsumeResult<string, string>>> queue,
        int count,
        CancellationToken cancellationToken)
    {
        var items = new List<Carrier<ConsumeResult<string, string>>>();
        var records = 0;

        await foreach (var item in queue.GetConsumingEnumerable(cancellationToken))
        {
            items.Add(item);
            if (item.HasValue && ++records >= count)
                break;
        }

        return items;
    }

    /// <summary>Collects carriers into <paramref name="items" /> until the queue completes (single consumer).</summary>
    private static async Task CollectIntoAsync(
        ReadOnlyQueue<Carrier<ConsumeResult<string, string>>> queue,
        List<Carrier<ConsumeResult<string, string>>> items,
        CancellationToken cancellationToken)
    {
        await foreach (var item in queue.GetConsumingEnumerable(cancellationToken))
            items.Add(item);
    }

    /// <summary>
    ///     Stops the flow and verifies it terminated with the expected cancellation: the external token interrupts
    ///     <see cref="FlowSource.ExecuteAsync" />'s wait, so the task ends with an
    ///     <see cref="OperationCanceledException" /> (e.g. <see cref="TaskCanceledException" />) — awaiting it both
    ///     confirms the clean shutdown and distinguishes it from an unexpected fault.
    /// </summary>
    private static async Task StopAsync(Task runTask, CancellationTokenSource cts)
    {
        await cts.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => runTask);
    }
}
