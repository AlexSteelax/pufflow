using Steelax.Pufflow.Common;
using Steelax.Pufflow.Operators.Kafka.Tests.Common;
using Steelax.Pufflow.Progress;
using Steelax.Pufflow.Sdk.Test;
using Xunit;

namespace Steelax.Pufflow.Operators.Kafka.Tests;

public static partial class KafkaSourceTests
{
    /// <summary>
    ///     Records are consumed in order, carry strictly-advancing watermarks, and — once the reader confirms
    ///     the progress — the recorded offsets are stored (the windows are flushed).
    /// </summary>
    public sealed class Consumption
    {
        [Fact(Timeout = TimeoutMs)]
        public async Task Records_AreConsumedInOrder_AndCommitted()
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

            for (var i = 0; i < 10; i++)
                Assert.True(consumer.Writer.TryWrite(new KeyValuePair<string, string>($"k{i}", $"v{i}")));

            // Let the records reach the sink, then confirm the whole stream as processed: the Completed
            // watermark is not special and is greater than any real tick, so the progress interval flushes
            // every window.
            await Task.Delay(200, cts.Token);
            tracker.SetProgress(Watermark.Completed);
            await Task.Delay(50, cts.Token); // the progress interval flushes the windows

            // End-of-stream: the consume loop stops and the output completes with TestChannelCompletedException;
            // the sink loop faults with it, so ExecuteAsync surfaces an AggregateException.
            consumer.Writer.TryComplete();

            var aggregate = await Assert.ThrowsAsync<AggregateException>(() => runTask);
            Assert.IsType<TestChannelCompletedException>(Assert.Single(aggregate.InnerExceptions));

            var items = queue.TakeAll(CancellationToken.None);

            // All records are delivered, in the produced order.
            var values = TestHelper.ToResultValues(items.ToValues()).ToList();
            Assert.Equal(10, values.Count);
            Assert.Equal(Enumerable.Range(0, 10).Select(static i => $"v{i}"), values);

            // Every record carries a real watermark and progress is strictly increasing (manual provider).
            var watermarks = items.ToWatermarks().ToArray();
            Assert.True(watermarks.Length >= 10, "every record must carry a real watermark");
            for (var i = 1; i < watermarks.Length; i++)
                Assert.True(watermarks[i - 1] < watermarks[i], "progress must be strictly increasing");

            // The windows were flushed: the recorded offsets are stored.
            var committed = consumer.Commit();
            var partitionCommitted = Assert.Single(committed);
            Assert.Equal("default", partitionCommitted.Topic);
            Assert.Equal(0, partitionCommitted.Partition.Value);
            Assert.Equal(9, partitionCommitted.Offset.Value);
        }
    }
}
