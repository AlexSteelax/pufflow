using Steelax.Pufflow.Operators.Warming;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Tests.Warming;

/// <summary>
///     Tests for the resumable result enumerator (<see cref="JobDescriptor{TKey,TWarm,THasher}.NextResult" />
///     / <see cref="JobDescriptor{TKey,TWarm,THasher}.GetResult" />): states, key order, watermark delivery,
///     exhaustion and the boundary cases of full/empty segments.
/// </summary>
public static partial class JobDescriptorTests
{
    public sealed class Enumeration
    {
        [Fact]
        public void JobWritesEveryKey_ReportsKeyValuePair()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 4);

            descriptor.Append(1, Watermark.From(10));
            descriptor.Append(2, Watermark.From(20));
            descriptor.RunJob(new WarmingHelper.SyncJobFactory(), CancellationToken.None);

            var results = Collect(descriptor);

            Assert.Equal([(1, "W1"), (2, "W2")], results.Select(static r => (r.Key, r.Value)));
            Assert.All(results, static r => Assert.Equal(WarmResult.KeyValuePair, r.State));
        }

        [Fact]
        public void JobWritesNoResult_ReportsKeyOnly()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 4);

            descriptor.Append(1, Watermark.From(10));
            descriptor.RunJob(new WarmingHelper.PartialJobFactory([]), CancellationToken.None);

            Assert.True(descriptor.NextResult());
            var state = descriptor.GetResult(out var key, out var value, out _);

            Assert.Equal(WarmResult.KeyOnly, state);
            Assert.Equal(1, key);
            Assert.Null(value);
        }

        [Fact]
        public void JobWritesSubset_ReportsEveryKeyExactlyOnce()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 4);

            descriptor.Append(1, Watermark.From(10));
            descriptor.Append(2, Watermark.From(20));
            descriptor.Append(3, Watermark.From(30));
            descriptor.RunJob(new WarmingHelper.PartialJobFactory([1, 3]), CancellationToken.None);

            var results = Collect(descriptor);

            Assert.Equal([(1, "W1", true), (2, null, false), (3, "W3", true)],
                results.Select(static r => (r.Key, (string?)r.Value, r.State == WarmResult.KeyValuePair)));
        }

        [Fact]
        public void Watermark_DeliveredWithLastKeyOnly()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 4);

            descriptor.Append(1, Watermark.From(10));
            descriptor.Append(2, Watermark.From(20));
            descriptor.Append(3, Watermark.From(30));
            descriptor.RunJob(new WarmingHelper.SyncJobFactory(), CancellationToken.None);

            var results = Collect(descriptor);

            Assert.Equal([Watermark.Nothing, Watermark.Nothing, Watermark.From(30)],
                results.Select(static r => r.Watermark));
        }

        [Fact]
        public void FullSegment_EnumeratesExactlyCapacityKeys()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            descriptor.Append(1, Watermark.From(10));
            descriptor.Append(2, Watermark.From(20));
            descriptor.RunJob(new WarmingHelper.SyncJobFactory(), CancellationToken.None);

            var keys = Collect(descriptor).Select(static r => r.Key);

            Assert.Equal([1, 2], keys);
            Assert.False(descriptor.NextResult());
        }

        [Fact]
        public void PartialSegment_EnumeratesExactlyCountKeys()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 4);

            descriptor.Append(1, Watermark.From(10));
            descriptor.Append(2, Watermark.From(20));
            descriptor.RunJob(new WarmingHelper.SyncJobFactory(), CancellationToken.None);

            var keys = Collect(descriptor).Select(static r => r.Key);

            Assert.Equal([1, 2], keys);
            Assert.False(descriptor.NextResult());
        }

        [Fact]
        public void Exhausted_RepeatedlyReturnsFalse()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            descriptor.Append(1, Watermark.From(10));
            descriptor.RunJob(new WarmingHelper.SyncJobFactory(), CancellationToken.None);

            Assert.True(descriptor.NextResult());
            Assert.False(descriptor.NextResult());
            Assert.False(descriptor.NextResult());
        }

        [Fact]
        public void GetResult_BeforeNextResult_ReturnsUndefined()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            descriptor.Append(1, Watermark.From(10));
            descriptor.RunJob(new WarmingHelper.SyncJobFactory(), CancellationToken.None);

            var state = descriptor.GetResult(out var key, out var value, out var watermark);

            Assert.Equal(WarmResult.Undefined, state);
            Assert.Equal(0, key);
            Assert.Null(value);
            Assert.True(watermark.IsNothing);
        }
    }
}
