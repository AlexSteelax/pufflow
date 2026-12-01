using Steelax.Pufflow.Operators.Warming;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Tests.Warming;

/// <summary>
///     Tests for the reuse and disposal lifecycle of
///     <see cref="JobDescriptor{TKey,TWarm,THasher}" />: <see cref="JobDescriptor{TKey,TWarm,THasher}.Recycle" />
///     resets for reuse, and the synchronous/asynchronous disposal paths are guarded and correct.
/// </summary>
public static partial class JobDescriptorTests
{
    public sealed class Lifecycle
    {
        [Fact]
        public void Recycle_ResetsForReuse()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            descriptor.Append(1, Watermark.From(10));
            descriptor.RunJob(new WarmingHelper.SyncJobFactory(), CancellationToken.None);
            _ = Collect(descriptor);

            descriptor.Recycle();

            Assert.False(descriptor.IsSealed);
            Assert.False(descriptor.IsAssigned);
            Assert.False(descriptor.IsCompleted);

            descriptor.Append(2, Watermark.From(20));
            descriptor.RunJob(new WarmingHelper.SyncJobFactory(), CancellationToken.None);

            var keys = Collect(descriptor).Select(static r => r.Key);

            Assert.Equal([2], keys);
        }

        [Fact]
        public void Recycle_Twice_IsSafe()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            descriptor.Append(1, Watermark.From(10));
            descriptor.RunJob(new WarmingHelper.SyncJobFactory(), CancellationToken.None);

            descriptor.Recycle();
            descriptor.Recycle();
        }

        [Fact]
        public void Recycle_WhileJobRunning_ThrowsInvalidOperation()
        {
            var factory = new WarmingHelper.TcsJobFactory();
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            descriptor.Append(1, Watermark.From(10));
            descriptor.RunJob(factory, CancellationToken.None);

            Assert.Throws<InvalidOperationException>(() => descriptor.Recycle());

            factory.Source[0].SetResult();
        }

        [Fact]
        public void Dispose_WhileJobRunning_ThrowsInvalidOperation()
        {
            var factory = new WarmingHelper.TcsJobFactory();
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            descriptor.Append(1, Watermark.From(10));
            descriptor.RunJob(factory, CancellationToken.None);

            Assert.Throws<InvalidOperationException>(() => descriptor.Dispose());

            factory.Source[0].SetResult();
        }

        [Fact]
        public void Dispose_AfterCompletion_DisposesJob()
        {
            var job = new WarmingHelper.TrackingJob();
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            descriptor.Append(1, Watermark.From(10));
            descriptor.RunJob(new WarmingHelper.ManualJobFactory(() => job), CancellationToken.None);

            descriptor.Dispose();

            Assert.True(job.Disposed);
        }

        [Fact]
        public async Task DisposeAsync_WhileJobRunning_AwaitsAndDisposes()
        {
            var tcs = new TaskCompletionSource();
            var job = new WarmingHelper.TcsTrackingJob(tcs);
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            descriptor.Append(1, Watermark.From(10));
            _ = descriptor.RunJob(new WarmingHelper.ManualJobFactory(() => job), CancellationToken.None);

            tcs.SetResult();
            await descriptor.DisposeAsync();

            Assert.True(job.Disposed);
        }

        [Fact]
        public async Task DisposeAsync_FaultedJob_SuppressesTheFault()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            descriptor.Append(1, Watermark.From(10));
            _ = descriptor.RunJob(new WarmingHelper.FaultingJobFactory(), CancellationToken.None);

            await descriptor.DisposeAsync();
        }

        [Fact]
        public async Task DisposeAsync_WithoutJob_NoOp()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            await descriptor.DisposeAsync();
        }
    }
}
