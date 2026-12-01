using Steelax.Pufflow.Operators.Warming;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Tests.Warming;

/// <summary>Tests for the derived state flags of <see cref="JobDescriptor{TKey,TWarm,THasher}" />.</summary>
public static partial class JobDescriptorTests
{
    public sealed class State
    {
        [Fact]
        public void Constructor_WithCapacityLessThanOne_Throws()
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => new JobDescriptor<int, string, DefaultHasher<int>>(0));
        }

        [Fact]
        public void Initially_OpenAndUnassigned()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            Assert.False(descriptor.IsSealed);
            Assert.False(descriptor.IsAssigned);
            Assert.False(descriptor.IsCompleted);
        }

        [Fact]
        public void AfterAppend_StillOpen()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            descriptor.Append(1, Watermark.From(10));

            Assert.False(descriptor.IsSealed);
            Assert.False(descriptor.IsAssigned);
        }

        [Fact]
        public void WhenFull_AutoSeals()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 1);

            descriptor.Append(1, Watermark.From(10));

            Assert.True(descriptor.IsSealed);
        }

        [Fact]
        public void AfterRunJob_SealedAndAssigned()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            descriptor.Append(1, Watermark.From(10));
            descriptor.RunJob(new WarmingHelper.SyncJobFactory(), CancellationToken.None);

            Assert.True(descriptor.IsSealed);
            Assert.True(descriptor.IsAssigned);
        }

        [Fact]
        public void AfterSyncJob_Completed()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            descriptor.Append(1, Watermark.From(10));
            descriptor.RunJob(new WarmingHelper.SyncJobFactory(), CancellationToken.None);

            Assert.True(descriptor.IsCompleted);
        }
    }
}
