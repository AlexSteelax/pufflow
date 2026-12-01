using BenchmarkDotNet.Attributes;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Steelax.Pufflow.Abstractions;
using Steelax.Pufflow.Common;
using Steelax.Pufflow.Operators.Kafka;
using Steelax.Pufflow.Progress;
using Testcontainers.Kafka;

namespace Steelax.Pufflow.Benchmarks;

/// <summary>
///     Compares consuming a Kafka topic three ways: a plain <see cref="IConsumer{TKey,TValue}" /> loop
///     (<see cref="KafkaConsumptionBenchmark.Native"/>.NativeConsume), the same loop with a manual offset
///     commit every <see cref="CommitBatchSize" /> records
///     (<see cref="KafkaConsumptionBenchmark.Commit"/>.NativeCommitConsume), and the
///     <see cref="KafkaSource{TKey,TValue}" /> pipeline
///     (<see cref="KafkaConsumptionBenchmark.Pipeline"/>.PipelineConsume). All sides read the same
///     pre-filled stream (seeded once in <see cref="GlobalSetup" />, re-read via fresh consumer groups) and
///     discard every message; the pipeline side is laid out as
///     <c>source → Buffering → Detach</c> and pulled with the same <c>TryRead</c> + <c>WaitToReadAsync</c> loop
///     as any real consumer. Each scenario subscribes inside its measured loop, so the (identical) group join is
///     part of the measured time. Runs against a real broker (<c>confluentinc/cp-kafka:7.5.12</c> via
///     Testcontainers), like the integration tests.
/// </summary>
[MemoryDiagnoser]
[IterationCount(7)]
[WarmupCount(3)]
public partial class KafkaConsumptionBenchmark
{
    private const int ItemsPerInvoke = 10_000_000;
    private const int BufferCapacity = 256;
    private const int CommitBatchSize = 10_000;

    private static readonly KafkaSourceOptions Options = new(TimeSpan.FromMilliseconds(100))
    {
        WindowSize = 4,
        WindowLifetime = TimeSpan.FromMilliseconds(250),
        EmergencyCapacity = 16,
        ProgressInterval = TimeSpan.FromMilliseconds(50),
        IdleDueTime = TimeSpan.FromMilliseconds(100)
    };

    private KafkaContainer _container = null!;
    private string _bootstrap = null!;
    private string _topic = null!;

    private IConsumer<string, string> _consumer = null!;
    private WatermarkTracker _tracker = null!;
    private FlowSource _flow = null!;
    private CancellationTokenSource _cts = null!;
    private Task _runTask = null!;
    private IAsyncConsumator<Carrier<ConsumeResult<string, string>>> _reader = null!;

    [BenchmarkCancellation]
    public CancellationToken CancellationToken { get; set; }

    /// <summary>Starts the Kafka container (a single broker for the whole benchmark run).</summary>
    [GlobalSetup]
    public void GlobalSetup()
    {
        _container = new KafkaBuilder("confluentinc/cp-kafka:7.5.12")
            .WithKRaft()
            .WithCreateParameterModifier(parameter =>
            {
                parameter.HostConfig ??= new Docker.DotNet.Models.HostConfig();
                parameter.HostConfig.Tmpfs ??= new Dictionary<string, string>();
                parameter.HostConfig.Tmpfs["/var/lib/kafka/data"] = "rw,size=4g,uid=1000,gid=1000";
            })
            .WithVendor(KafkaVendor.Confluent)
            .Build();

        _container.StartAsync(CancellationToken).Wait(CancellationToken);
        _bootstrap = _container.GetBootstrapAddress();

        // Fill the broker once: every scenario and iteration re-reads the same stream through a fresh
        // consumer group (Earliest reset), so the data is identical across all runs.
        _topic = PrepareTopic();
    }

    /// <summary>Stops and releases the Kafka container.</summary>
    [GlobalCleanup]
    public void GlobalCleanup()
    {
        _container.StopAsync(CancellationToken).Wait(CancellationToken);
        _container.DisposeAsync().AsTask().Wait(CancellationToken);
    }

    /// <summary>Stops the flow and releases the consumer of the finished iteration.</summary>
    [IterationCleanup]
    public void Cleanup()
    {
        _cts?.Cancel();

        try
        {
            _runTask?.GetAwaiter().GetResult();
        }
        catch (OperationCanceledException)
        {
            // A cancelled infinite source is the expected stop.
        }

        _flow?.Dispose();
        _consumer?.Close();
        _consumer?.Dispose();
    }

    /// <summary>
    ///     Seeds the broker once: creates a single-partition topic with <see cref="ItemsPerInvoke" /> records.
    ///     Scenarios re-read the same stream via fresh consumer groups, so the topic is never re-filled.
    /// </summary>
    private string PrepareTopic()
    {
        var topic = $"pufflow-bench-{Guid.NewGuid():N}";

        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _bootstrap }).Build())
            admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 1 }])
                .Wait(CancellationToken);

        using var producer = new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = _bootstrap,
            LingerMs = 5
        }).Build();

        for (var i = 0; i < ItemsPerInvoke; i++)
            producer.Produce(topic, new Message<string, string> { Key = i.ToString(), Value = "value" });

        producer.Flush(CancellationToken);

        return topic;
    }

    private static string NewGroupId() => $"grp-{Guid.NewGuid():N}";

    /// <summary>
    ///     A production-shaped consumer. Offset storing is automatic for the plain native baseline and explicit
    ///     (via <see cref="KafkaSource{TKey,TValue}" />) for the pipeline; the transactional baseline keeps both
    ///     off and commits offsets inside producer transactions.
    /// </summary>
    private static IConsumer<string, string> CreateConsumer(
        string bootstrap,
        string groupId,
        bool autoOffsetStore,
        bool enableAutoCommit = true) =>
        new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = bootstrap,
            GroupId = groupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = enableAutoCommit,
            EnableAutoOffsetStore = autoOffsetStore,
            AllowAutoCreateTopics = true
        }).Build();
}
