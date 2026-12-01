using Steelax.Pufflow.Operators.Warming;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Tests.Warming;

/// <summary>
///     Tests for <see cref="JobDescriptor{TKey,TWarm,THasher}.RunJob" />: key delivery, the empty fast path
///     and the assignment guard.
/// </summary>
public static partial class JobDescriptorTests
{
    public sealed class RunJob
    {
        [Fact]
        public void DeliversExactlyTheBufferedKeys()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 4);

            descriptor.Append(1, Watermark.From(10));
            descriptor.Append(2, Watermark.From(20));
            descriptor.RunJob(new WarmingHelper.SyncJobFactory(), CancellationToken.None);

            var results = Collect(descriptor);

            Assert.Equal([(1, "W1", true), (2, "W2", true)],
                results.Select(static r => (r.Key, r.Value, r.State == WarmResult.KeyValuePair)));
        }

        [Fact]
        public void PreservesKeyOrder()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 4);

            descriptor.Append(3, Watermark.From(30));
            descriptor.Append(1, Watermark.From(10));
            descriptor.Append(2, Watermark.From(20));
            descriptor.RunJob(new WarmingHelper.SyncJobFactory(), CancellationToken.None);

            var keys = Collect(descriptor).Select(static r => r.Key);

            Assert.Equal([3, 1, 2], keys);
        }

        [Fact]
        public void EmptyDescriptor_FastPath_NoJobCreated()
        {
            var factory = new WarmingHelper.PartialJobFactory([]);
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            descriptor.RunJob(factory, CancellationToken.None);

            Assert.Equal(0, factory.CreatedCount);
            Assert.True(descriptor.IsAssigned);
            Assert.True(descriptor.IsCompleted);
            Assert.False(descriptor.NextResult());
        }

        [Fact]
        public async Task RunJob_Twice_ThrowsInvalidOperation()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            descriptor.Append(1, Watermark.From(10));
            await descriptor.RunJob(new WarmingHelper.SyncJobFactory(), TestContext.Current.CancellationToken);

            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                descriptor.RunJob(new WarmingHelper.SyncJobFactory(), TestContext.Current.CancellationToken));
        }

        [Fact]
        public void HandsJobASnapshot_NotTheInternalBuffer()
        {
            var descriptor = new JobDescriptor<int, string, DefaultHasher<int>>(capacity: 2);

            descriptor.Append(1, Watermark.From(10));
            descriptor.RunJob(new WarmingHelper.ManualJobFactory(KeyMutatingJob.Create), CancellationToken.None);

            // The job mutated its key array; the descriptor's own buffer is unaffected.
            Assert.True(descriptor.NextResult());
            var state = descriptor.GetResult(out var key, out _, out _);

            Assert.Equal(WarmResult.KeyOnly, state);
            Assert.Equal(1, key);
        }

        /// <summary>A job that overwrites its key array to prove the snapshot is a defensive copy.</summary>
        private sealed class KeyMutatingJob : IAsyncJob<int, string>
        {
            public static KeyMutatingJob Create() => new();

            public Task ExecuteAsync(int[] keys, ResultHolder<int, string> holder, CancellationToken cancellationToken)
            {
                keys[0] = -1;

                return Task.CompletedTask;
            }

            public void Dispose() { }
        }
    }
}
