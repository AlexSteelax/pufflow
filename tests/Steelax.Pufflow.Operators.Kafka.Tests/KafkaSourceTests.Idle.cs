using Steelax.Pufflow.Common;
using Steelax.Pufflow.Operators.Kafka.Tests.Common;
using Steelax.Pufflow.Sdk.Test;
using Xunit;

namespace Steelax.Pufflow.Operators.Kafka.Tests;

public static partial class KafkaSourceTests
{
    /// <summary>
    ///     When the stream goes quiet, the source emits a bare progress marker (a fresh watermark with no
    ///     payload) so the merged stream's watermark keeps advancing after silence.
    /// </summary>
    public sealed class Idle
    {
        [Fact(Timeout = TimeoutMs)]
        public async Task QuietSource_EmitsBareProgressMarker()
        {
            var consumer = new TestConsumer<string, string>(timeProvider: null);
            var tracker = WatermarkTracker.Create();
            var provider = new TestWatermarkProvider();

            using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
            await using var flow = new FlowSource();
            flow
                .OnKafkaSource(DefaultOptions())
                .Watch(tracker)
                .HandleExceptionWhen(ex => ex is not TestChannelCompletedException)
                .CustomProviders(provider, null)
                .Use(consumer)
                .Sink(out var queue);

            var runTask = flow.ExecuteAsync(cts.Token);

            // One record, then an idle stream — the quiet tail must push a bare progress marker.
            Assert.True(consumer.Writer.TryWrite(new KeyValuePair<string, string>("k0", "v0")));
            await Task.Delay(300, cts.Token);

            // End-of-stream: the consume loop stops and the output completes with TestChannelCompletedException;
            // the sink loop faults with it, so ExecuteAsync surfaces an AggregateException.
            consumer.Writer.TryComplete();

            var aggregate = await Assert.ThrowsAsync<AggregateException>(() => runTask);
            Assert.IsType<TestChannelCompletedException>(Assert.Single(aggregate.InnerExceptions));

            var items = queue.TakeAll(CancellationToken.None);

            Assert.Contains("v0", TestHelper.ToResultValues(items.ToValues()));
            Assert.Contains(items, static it => it is { HasValue: false, HasWatermark: true });
        }
    }
}
