using Steelax.Pufflow.Operators.Warming;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Tests.Warming;

/// <summary>
///     Scale and reuse tests for <see cref="BatchDispatcher{TKey,TWarm,THasher}" />: many batches emitted in
///     order, pool recycling without stale results, the no-pooling disposal path and a large volume with no
///     loss or duplicates.
/// </summary>
public static partial class BatchDispatcherTests
{
    public sealed class Scale
    {
        [Fact]
        public async Task ManyBatches_AllEmittedInOrder()
        {
            await using var dispatcher = Create(batchCapacity: 3, maxConcurrency: 2, maxQueued: 16);

            for (var i = 1; i <= 30; i++)
                Assert.True(dispatcher.TryAdd(i, Watermark.From(i * 10L)));

            var results = Drain(dispatcher);

            Assert.Equal(30, results.Count);
            Assert.Equal(Enumerable.Range(1, 30), results.Select(static r => r.Key));
            Assert.Equal(Enumerable.Range(1, 30).Select(static i => $"W{i}"), results.Select(static r => r.Value));

            // 30 keys over a capacity of 3 → 10 batches → 10 covering watermarks.
            Assert.Equal(10, results.Count(static r => !r.Watermark.IsNothing));
        }

        [Fact]
        public async Task HasAnyJob_Transitions()
        {
            await using var dispatcher = Create();

            Assert.False(dispatcher.HasAnyJob);

            AddKeys(dispatcher, 1, 2);
            Assert.True(dispatcher.HasAnyJob);

            Drain(dispatcher);
            Assert.False(dispatcher.HasAnyJob);
        }

        [Fact]
        public async Task RepeatedBatches_NoStaleResults()
        {
            await using var dispatcher = Create(batchCapacity: 2, maxConcurrency: 1, maxQueued: 4, maxPooledJobsRatio: 1);

            for (var round = 0; round < 5; round++)
            {
                var first = round * 2 + 1;
                AddKeys(dispatcher, first, first + 1);

                var results = Drain(dispatcher);

                Assert.Equal([first, first + 1], results.Select(static r => r.Key));
                Assert.Equal([$"W{first}", $"W{first + 1}"], results.Select(static r => r.Value));
            }
        }

        [Fact]
        public async Task NoPooling_DisposesOnReturn()
        {
            await using var dispatcher = Create(batchCapacity: 2, maxConcurrency: 1, maxQueued: 4, maxPooledJobsRatio: 0);

            for (var round = 0; round < 5; round++)
            {
                var first = round * 2 + 1;
                AddKeys(dispatcher, first, first + 1);
                Drain(dispatcher);
            }

            Assert.False(dispatcher.HasAnyJob);
        }

        [Fact]
        public async Task LargeVolume_NoLossNoDuplicates()
        {
            const int count = 50_001;

            await using var dispatcher = Create(batchCapacity: 8, maxConcurrency: 4, maxQueued: 64);
            var collected = new List<int>(count);

            for (var i = 0; i < count; i++)
            {
                Assert.True(dispatcher.TryAdd(i, Watermark.From((long)i * 10)));

                // Drain completed batches as they fill (sync jobs complete inline).
                while (dispatcher.NextResult())
                {
                    var state = dispatcher.GetResult(out var key, out _, out _);
                    collected.Add(key);
                }
            }

            // The source is exhausted — flush the final partial tail and drain the remainder.
            Assert.True(dispatcher.ForceAssign());
            while (dispatcher.NextResult())
            {
                var state = dispatcher.GetResult(out var key, out _, out _);
                collected.Add(key);
            }

            Assert.Equal(count, collected.Count);
            for (var i = 0; i < count; i++)
                Assert.Equal(i, collected[i]);
        }
    }
}
