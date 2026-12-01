using Steelax.Pufflow.Common;
using Steelax.Pufflow.Operators.Kafka.Tests.Common;
using Steelax.Pufflow.Sdk.Test;
using Steelax.Pufflow.Sdk.Test.Common;
using Xunit;

namespace Steelax.Pufflow.Operators.Kafka.Tests;

public static partial class KafkaSourceTests
{
    /// <summary>
    ///     When the output cannot accept records (a gated sink), the source falls into Blocked mode: it seeks
    ///     the record back and pauses the partition. Once capacity frees, the partition is resumed and every
    ///     record is delivered without loss.
    /// </summary>
    public sealed class Backpressure
    {
        [Fact(Timeout = TimeoutMs)]
        public async Task BlockedOutput_PausesAndResumesWithoutLoss()
        {
            var consumer = new TestConsumer<string, string>(timeProvider: null);
            var tracker = WatermarkTracker.Create();
            var provider = new TestWatermarkProvider();

            // The gated sink holds the output until the throttle is resumed.
            await using var throttle = new Throttle(TimeSpan.FromMilliseconds(5), TestContext.Current.CancellationToken);
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
            await using var flow = new FlowSource();
            flow
                .OnKafkaSource(BlockedOptions())
                .Watch(tracker)
                .HandleExceptionWhen(ex => ex is not TestChannelCompletedException)
                .CustomProviders(provider, null)
                .Use(consumer)
                .Sink(out var queue, moveNext: throttle);

            var runTask = flow.ExecuteAsync(cts.Token);

            for (var i = 0; i < 5; i++)
                Assert.True(consumer.Writer.TryWrite(new KeyValuePair<string, string>($"k{i}", $"v{i}")));

            // The gated sink holds the output: the source must fall into Blocked and pause the partition.
            await WaitUntilAsync(() => consumer.Seeks.Count > 0, cts.Token);
            Assert.NotEmpty(consumer.PausedPartitions);

            // Release the sink: the source must recover (resume) and deliver everything without loss.
            throttle.Resume();
            await Task.Delay(300, cts.Token);

            Assert.Empty(consumer.PausedPartitions);

            // End-of-stream: the consume loop stops and the output completes with TestChannelCompletedException;
            // the gated sink loop faults with it, so ExecuteAsync surfaces an AggregateException.
            consumer.Writer.TryComplete();

            var aggregate = await Assert.ThrowsAsync<AggregateException>(() => runTask);
            var inner = Assert.Single(aggregate.InnerExceptions);
            Assert.IsType<TestChannelCompletedException>(inner);

            var items = queue.TakeAll(CancellationToken.None);
            var values = TestHelper.ToResultValues(items.ToValues()).ToList();
            Assert.Equal(Enumerable.Range(0, 5).Select(static i => $"v{i}"), values);
        }
    }
}
