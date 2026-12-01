using Steelax.Pufflow.Common;
using Steelax.Pufflow.Operators.Kafka.Tests.Fixtures;
using Steelax.Pufflow.Sdk.Test;
using Xunit;

namespace Steelax.Pufflow.Operators.Kafka.Tests;

public static partial class IntegrationTests
{
    /// <summary>Multi-partition consumption: records from every partition are delivered.</summary>
    [Collection(TestCollections.Sequential)]
    public sealed class Partitions(ApplicationFixture application)
    {
        [Fact(Timeout = 30_000)]
        public async Task MultiPartitionTopic_ConsumesAllPartitions()
        {
            const int partitions = 3;
            const int count = 30;

            var bootstrap = application.KafkaContainer.GetBootstrapAddress();
            var topic = CreateTopicName();
            await EnsureTopicAsync(bootstrap, topic, partitions);
            await ProduceAsync(bootstrap, topic, count, partitions);

            using var consumer = CreateConsumer(bootstrap, $"grp-{Guid.NewGuid():N}");
            consumer.Subscribe(topic);

            using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
            await using var flow = new FlowSource();
            flow
                .OnKafkaSource(DefaultOptions)
                .Watch(WatermarkTracker.Create())
                .Use(consumer)
                .Sink(out var queue);

            var runTask = flow.ExecuteAsync(cts.Token); // infinite source — never awaited

            var items = await CollectExactlyAsync(queue, count, cts.Token);
            var values = TestHelper.ToResultValues(items.ToValues()).ToList();

            // Every message is delivered (the per-partition delivery order may interleave).
            Assert.Equal(count, values.Count);
            Assert.Equal(
                Enumerable.Range(0, count).Select(static i => $"value-{i}").ToHashSet(),
                values.ToHashSet());

            // Records from all partitions of the topic are consumed.
            Assert.Equal(partitions, items.ToValues().Select(static it => it.Partition.Value).Distinct().Count());

            await StopAsync(runTask, cts);
        }

        [Fact(Timeout = 30_000)]
        public async Task MultipleTopics_ConsumesAllTopics()
        {
            const int perTopic = 10;

            var bootstrap = application.KafkaContainer.GetBootstrapAddress();
            var topicA = CreateTopicName();
            var topicB = CreateTopicName();
            await ProduceAsync(bootstrap, topicA, perTopic);
            await ProduceAsync(bootstrap, topicB, perTopic);

            using var consumer = CreateConsumer(bootstrap, $"grp-{Guid.NewGuid():N}");
            consumer.Subscribe([topicA, topicB]);

            using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
            await using var flow = new FlowSource();
            flow
                .OnKafkaSource(DefaultOptions)
                .Watch(WatermarkTracker.Create())
                .Use(consumer)
                .Sink(out var queue);

            var runTask = flow.ExecuteAsync(cts.Token); // infinite source — never awaited

            var items = await CollectExactlyAsync(queue, perTopic * 2, cts.Token);
            var values = TestHelper.ToResultValues(items.ToValues()).ToList();

            // Every message is delivered (the per-topic delivery order may interleave).
            Assert.Equal(perTopic * 2, values.Count);
            Assert.Equal(
                Enumerable.Range(0, perTopic).Select(static i => $"value-{i}").ToHashSet(),
                values.ToHashSet());

            // Records from both topics are consumed — the window key space ties on the topic name.
            Assert.Equal([topicA, topicB], items.ToValues().Select(static it => it.Topic).ToHashSet());

            await StopAsync(runTask, cts);
        }
    }
}
