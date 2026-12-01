using Steelax.Pufflow.Operators.Warming;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Tests.Warming;

/// <summary>
///     Tests for <see cref="JobDescriptor{TKey,TWarm,THasher}.Append(TKey,Watermark)" /> and the watermark
///     folding overload.
/// </summary>
public static partial class JobDescriptorTests
{
    public sealed class Append
    {
        [Fact]
        public void KeepsMaximumWatermark()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 4);

            descriptor.Append(1, Watermark.From(10));
            descriptor.Append(2, Watermark.From(30));
            descriptor.Append(3, Watermark.From(20));
            descriptor.RunJob(new WarmingHelper.SyncJobFactory(), CancellationToken.None);

            // The covering watermark is delivered with the final iteration.
            var results = Collect(descriptor);

            Assert.Equal(Watermark.From(30), results[^1].Watermark);
        }

        [Fact]
        public void Watermark_FoldedOnEmptyDescriptor_YieldsWatermarkOnly()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            descriptor.Append(Watermark.From(10));
            descriptor.Append(Watermark.From(30));
            descriptor.Append(Watermark.From(20));
            descriptor.RunJob(new WarmingHelper.SyncJobFactory(), CancellationToken.None);

            Assert.True(descriptor.NextResult());
            var state = descriptor.GetResult(out _, out _, out var watermark);

            Assert.Equal(WarmResult.WatermarkOnly, state);
            Assert.Equal(Watermark.From(30), watermark);

            Assert.False(descriptor.NextResult());
        }

        [Fact]
        public void WhenFull_ThrowsInvalidOperation()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 1);

            descriptor.Append(1, Watermark.From(10));

            Assert.Throws<InvalidOperationException>(() => descriptor.Append(2, Watermark.From(20)));
        }

        [Fact]
        public void AfterRun_ThrowsInvalidOperation()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            descriptor.Append(1, Watermark.From(10));
            descriptor.RunJob(new WarmingHelper.SyncJobFactory(), CancellationToken.None);

            Assert.Throws<InvalidOperationException>(() => descriptor.Append(2, Watermark.From(20)));
        }

        [Fact]
        public void Watermark_AfterSealed_ThrowsInvalidOperation()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 1);

            descriptor.Append(1, Watermark.From(10));

            Assert.Throws<InvalidOperationException>(() => descriptor.Append(Watermark.From(20)));
        }
    }
}
