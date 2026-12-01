using Confluent.Kafka;
using Steelax.Pufflow.Common;
using Steelax.Pufflow.Operators.Kafka.Tests.Fixtures;
using Steelax.Pufflow.Progress;
using Steelax.Pufflow.Sdk.Test;
using Xunit;

namespace Steelax.Pufflow.Operators.Kafka.Tests;

public static partial class IntegrationTests
{
    /// <summary>Idle behavior on an empty topic: bare progress markers, no records, and connection liveness.</summary>
    [Collection(TestCollections.Sequential)]
    public sealed class Idle(ApplicationFixture application)
    {
        [Fact(Timeout = 30_000)]
        public async Task EmptyTopic_ConsumesNothing_EmitsMarkers()
        {
            var bootstrap = application.KafkaContainer.GetBootstrapAddress();
            var topic = CreateTopicName();
            await EnsureTopicAsync(bootstrap, topic);

            using var consumer = CreateConsumer(bootstrap, $"grp-{Guid.NewGuid():N}");
            consumer.Subscribe(topic);

            using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
            await using var flow = new FlowSource();
            flow
                .OnKafkaSource(DefaultOptions)
                .Watch(WatermarkTracker.Create())
                .Use(consumer)
                .Sink(out var queue);

            var items = new List<Carrier<ConsumeResult<string, string>>>();
            var runTask = flow.ExecuteAsync(cts.Token); // infinite source — never awaited

            // Wait several waiting cycles: while idle, the source pushes bare progress markers, but never a
            // consumed record on an empty topic.
            await Task.Delay(500, cts.Token);

            // Sample what has accumulated in the queue with a bounded drain — the stream never ends, so the
            // drain must be cut off instead of awaited to completion.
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
            Assert.Contains(items, static it => it is { HasValue: false, HasWatermark: true });

            await StopAsync(runTask, cts);
        }

        [Fact(Timeout = 60_000)]
        public async Task SmallClientTimeouts_KeepsConnectionAlive()
        {
            // Scenario: the consumer is configured with aggressive client timeouts (small Session.Timeout and
            // MaxPollInterval). On an empty topic the source stays idle; the pipeline must stay alive longer
            // than the client timeouts — the idle polling keeps the group session healthy — and afterwards
            // must still consume newly produced messages.
            var bootstrap = application.KafkaContainer.GetBootstrapAddress();
            var topic = CreateTopicName();
            await EnsureTopicAsync(bootstrap, topic);

            using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
            {
                BootstrapServers = bootstrap,
                GroupId = $"grp-{Guid.NewGuid():N}",
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoCommit = false,
                EnableAutoOffsetStore = false, // the source stores offsets explicitly via StoreOffset
                // The broker enforces group.min.session.timeout.ms = 6000 by default; 5000 is rejected with
                // "Invalid session timeout". Use the minimum allowed value to keep the test aggressive.
                SessionTimeoutMs = 6000,
                MaxPollIntervalMs = 6000
            }).Build();

            consumer.Subscribe(topic);

            using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
            await using var flow = new FlowSource();
            flow
                .OnKafkaSource(DefaultOptions)
                .Watch(WatermarkTracker.Create())
                .Use(consumer)
                .Sink(out var queue);

            var items = new List<Carrier<ConsumeResult<string, string>>>();
            var runTask = flow.ExecuteAsync(cts.Token); // infinite source — never awaited

            // Stay idle well beyond the client's Session.Timeout. The idle source must not fault and keeps
            // pushing bare progress markers while never consuming a record on an empty topic.
            await Task.Delay(TimeSpan.FromSeconds(12), cts.Token);

            Assert.False(runTask.IsFaulted, "the idle Kafka source must not fault within the client timeouts");

            // Sample what has accumulated in the queue with a bounded drain — the stream never ends, so the
            // drain must be cut off instead of awaited to completion.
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
            Assert.Contains(items, static it => it is { HasValue: false, HasWatermark: true });

            // The connection is still alive: a message produced now must be delivered.
            await ProduceAsync(bootstrap, topic, 1);
            var collected = await CollectExactlyAsync(queue, 1, cts.Token);

            var value = Assert.Single(collected, static it => it.HasValue);
            Assert.Equal("value-0", value.Value.Message.Value);

            await StopAsync(runTask, cts);
        }
    }
}
