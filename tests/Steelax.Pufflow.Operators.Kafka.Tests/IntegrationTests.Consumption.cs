using Confluent.Kafka;
using Steelax.Pufflow.Common;
using Steelax.Pufflow.Operators.Kafka.Tests.Fixtures;
using Steelax.Pufflow.Progress;
using Steelax.Pufflow.Sdk.Test;
using Xunit;

namespace Steelax.Pufflow.Operators.Kafka.Tests;

public static partial class IntegrationTests
{
    /// <summary>Consuming produced records: delivery order, watermarks and confirmed commits.</summary>
    [Collection(TestCollections.Sequential)]
    public sealed class Consumption(ApplicationFixture application)
    {
        [Fact(Timeout = 30_000)]
        public async Task ProducedMessages_AreConsumedInOrder()
        {
            var bootstrap = application.KafkaContainer.GetBootstrapAddress();
            var topic = CreateTopicName();
            const int count = 20;

            await ProduceAsync(bootstrap, topic, count);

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

            // All messages are delivered, in the produced order.
            Assert.Equal(Enumerable.Range(0, count).Select(static i => $"value-{i}"), values);

            // Progress never goes backwards. Records may carry no watermark (the system provider's tick
            // repeats within one millisecond — such records are emitted watermark-less by design).
            var watermarks = items.ToWatermarks().ToArray();
            for (var i = 1; i < watermarks.Length; i++)
                Assert.True(watermarks[i - 1] <= watermarks[i], "progress must be non-decreasing");

            await StopAsync(runTask, cts);
        }

        [Fact(Timeout = 30_000)]
        public async Task ConfirmedProgress_CommitsOffsets()
        {
            var bootstrap = application.KafkaContainer.GetBootstrapAddress();
            var topic = CreateTopicName();
            const int count = 10;

            await ProduceAsync(bootstrap, topic, count);

            using var consumer = CreateConsumer(
                bootstrap,
                $"grp-{Guid.NewGuid():N}",
                enableAutoCommit: true,
                autoCommitIntervalMs: 200);
            consumer.Subscribe(topic);

            var tracker = WatermarkTracker.Create();

            using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
            await using var flow = new FlowSource();
            flow
                .OnKafkaSource(DefaultOptions)
                .Watch(tracker)
                .Use(consumer)
                .Sink(out var queue);

            var runTask = flow.ExecuteAsync(cts.Token); // infinite source — never awaited

            await CollectExactlyAsync(queue, count, cts.Token);

            // Confirm the whole stream as processed: the stored offsets are committed by the consumer's
            // auto-commit interval, so the group's committed position must advance past the last record.
            tracker.SetProgress(Watermark.Completed);
            await Task.Delay(1_000, cts.Token);

            var committed = consumer.Committed(TimeSpan.FromSeconds(5));
            var partitionCommitted = Assert.Single(committed, it => it.Topic == topic);
            Assert.True(partitionCommitted.Offset.Value >= count - 1,
                $"the committed offset must advance past the last record (got {partitionCommitted.Offset.Value})");

            await StopAsync(runTask, cts);
        }

        [Fact(Timeout = 60_000)]
        public async Task HighVolume_ConsumesAllRecordsWithoutLoss()
        {
            const int count = 300;

            var bootstrap = application.KafkaContainer.GetBootstrapAddress();
            var topic = CreateTopicName();
            await ProduceAsync(bootstrap, topic, count);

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

            // A volume well above the window pool (WindowSize = 4) exercises window rotation, consolidation
            // and repeated flushes — everything must be delivered, in order.
            var items = await CollectExactlyAsync(queue, count, cts.Token);
            var values = TestHelper.ToResultValues(items.ToValues()).ToList();

            Assert.Equal(count, values.Count);
            Assert.Equal(Enumerable.Range(0, count).Select(static i => $"value-{i}"), values);

            await StopAsync(runTask, cts);
        }

        [Fact(Timeout = 60_000)]
        public async Task Restart_ContinuesFromCommittedOffset()
        {
            const int count = 10;

            var bootstrap = application.KafkaContainer.GetBootstrapAddress();
            var topic = CreateTopicName();
            await ProduceAsync(bootstrap, topic, count);

            var groupId = $"grp-{Guid.NewGuid():N}";

            // First session: consume everything and confirm the whole stream so the offsets are committed.
            var tracker = WatermarkTracker.Create();
            using (var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken))
            using (var consumer = CreateConsumer(bootstrap, groupId, enableAutoCommit: true, autoCommitIntervalMs: 200))
            {
                consumer.Subscribe(topic);

                await using var flow = new FlowSource();
                flow
                    .OnKafkaSource(DefaultOptions)
                    .Watch(tracker)
                    .Use(consumer)
                    .Sink(out var queue);

                var runTask = flow.ExecuteAsync(cts.Token); // infinite source — never awaited

                await CollectExactlyAsync(queue, count, cts.Token);
                tracker.SetProgress(Watermark.Completed);
                await Task.Delay(1_000, cts.Token); // the auto-commit interval flushes the stored offsets

                await StopAsync(runTask, cts);
            }

            // Second session in the same group: it must resume from the committed offset — the already
            // consumed records must not be redelivered.
            using (var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken))
            using (var consumer = CreateConsumer(bootstrap, groupId, enableAutoCommit: true, autoCommitIntervalMs: 200))
            {
                consumer.Subscribe(topic);

                await using var flow = new FlowSource();
                flow
                    .OnKafkaSource(DefaultOptions)
                    .Watch(WatermarkTracker.Create())
                    .Use(consumer)
                    .Sink(out var queue);

                var runTask = flow.ExecuteAsync(cts.Token); // infinite source — never awaited

                // Sample the queue with a bounded drain: no records may arrive.
                var items = new List<Carrier<ConsumeResult<string, string>>>();
                using var drain = CancellationTokenSource.CreateLinkedTokenSource(cts.Token);
                drain.CancelAfter(500);
                try
                {
                    await CollectIntoAsync(queue, items, drain.Token);
                }
                catch (OperationCanceledException)
                {
                }

                Assert.DoesNotContain(items, static it => it.HasValue);

                await StopAsync(runTask, cts);
            }
        }
    }
}
