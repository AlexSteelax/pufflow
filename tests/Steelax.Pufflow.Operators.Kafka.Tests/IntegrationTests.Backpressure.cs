using Confluent.Kafka;
using Steelax.Pufflow.Common;
using Steelax.Pufflow.Operators.Kafka.Tests.Fixtures;
using Steelax.Pufflow.Progress;
using Steelax.Pufflow.Sdk.Test;
using Steelax.Pufflow.Sdk.Test.Common;
using Xunit;

namespace Steelax.Pufflow.Operators.Kafka.Tests;

public partial class IntegrationTests
{
    /// <summary>
    ///     Sink backpressure against the real broker: a gated sink fills the parking buffer, the source falls
    ///     into Blocked mode (seek/pause), and once the sink drains, everything is delivered without loss.
    /// </summary>
    public sealed class Backpressure(ApplicationFixture application)
    {
        [Fact(Timeout = 60_000)]
        public async Task SlowSink_DeliversAllWithoutLoss()
        {
            const int count = 20;

            var bootstrap = application.KafkaContainer.GetBootstrapAddress();
            var topic = CreateTopicName();
            await ProduceAsync(bootstrap, topic, count);

            using var consumer = CreateConsumer(bootstrap, $"grp-{Guid.NewGuid():N}");
            consumer.Subscribe(topic);

            // The gated sink holds the output until the throttle is resumed.
            await using var throttle = new Throttle(TimeSpan.FromMilliseconds(5), TestContext.Current.CancellationToken);
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
            await using var flow = new FlowSource();
            flow
                .OnKafkaSource(BackpressureOptions)
                .Watch(WatermarkTracker.Create())
                .Use(consumer)
                .Sink(out var queue, moveNext: throttle);

            var runTask = flow.ExecuteAsync(cts.Token); // infinite source — never awaited

            // With the sink gated, the source must fall into Blocked (seek + pause on the real broker)
            // without faulting.
            await Task.Delay(2_000, cts.Token);
            Assert.False(runTask.IsFaulted, "the source must not fault under sink backpressure");

            // Release the sink: everything is delivered, in order, without loss.
            throttle.Resume();
            var items = await CollectExactlyAsync(queue, count, cts.Token);
            var values = TestHelper.ToResultValues(items.ToValues()).ToList();

            Assert.Equal(count, values.Count);
            Assert.Equal(Enumerable.Range(0, count).Select(static i => $"value-{i}"), values);

            await StopAsync(runTask, cts);
        }
    }
}
