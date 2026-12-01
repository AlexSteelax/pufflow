using Steelax.Pufflow.Operators.Warming;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Tests.Warming;

/// <summary>
///     Tests for the fault and cancellation contract of
///     <see cref="JobDescriptor{TKey,TWarm,THasher}" />: the fault surfaces on the first enumerator access
///     and the faulted job is disposed.
/// </summary>
public static partial class JobDescriptorTests
{
    public sealed class Faults
    {
        [Fact]
        public void FaultedJob_SurfacesOriginalException()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            descriptor.Append(1, Watermark.From(10));
            descriptor.RunJob(new WarmingHelper.FaultingJobFactory(), CancellationToken.None);

            var ex = Assert.Throws<InvalidOperationException>(() => descriptor.NextResult());

            Assert.Equal("boom", ex.Message);
        }

        [Fact]
        public void FaultedJob_DisposesTheJob()
        {
            var job = new WarmingHelper.TrackingJob(new InvalidOperationException("boom"));
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            descriptor.Append(1, Watermark.From(10));
            descriptor.RunJob(new WarmingHelper.ManualJobFactory(() => job), CancellationToken.None);

            Assert.Throws<InvalidOperationException>(() => descriptor.NextResult());
            Assert.True(job.Disposed);
        }

        [Fact]
        public void FaultedJob_RepeatedReadsKeepThrowing()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            descriptor.Append(1, Watermark.From(10));
            descriptor.RunJob(new WarmingHelper.FaultingJobFactory(), CancellationToken.None);

            Assert.Throws<InvalidOperationException>(() => descriptor.NextResult());
            Assert.Throws<InvalidOperationException>(() => descriptor.NextResult());
        }

        [Fact]
        public void CanceledJob_SurfacesCancellation()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            descriptor.Append(1, Watermark.From(10));
            descriptor.RunJob(new WarmingHelper.CanceledJobFactory(), CancellationToken.None);

            Assert.ThrowsAny<OperationCanceledException>(() => descriptor.NextResult());
        }
    }
}
