using Steelax.Pufflow.Operators.Warming;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Tests.Warming;

/// <summary>
///     Tests for the normal warming flow of <see cref="BatchDispatcher{TKey,TWarm,THasher}" />: a batch is
///     started once full, results are emitted head-of-line, and a partial tail is never started eagerly.
/// </summary>
public static partial class BatchDispatcherTests
{
    public sealed class Warming
    {
        [Fact]
        public async Task Fill_StartsJobSynchronouslyAndSignals()
        {
            var callback = new WarmingHelper.RecordingCallback();
            await using var dispatcher = Create(onReady: callback.Invoke, batchCapacity: 2);

            AddKeys(dispatcher, 1, 2);

            // The batch is full — the job started synchronously and raised the readiness signal.
            Assert.True(callback.Count > 0);

            var results = Drain(dispatcher);

            Assert.Equal(
                [(WarmResult.KeyValuePair, 1, "W1", Watermark.Nothing), (WarmResult.KeyValuePair, 2, "W2", Watermark.From(20))],
                results);
        }

        [Fact]
        public async Task PartialBatch_NotStartedInNormalFlow()
        {
            var factory = new WarmingHelper.SyncJobFactory();
            await using var dispatcher = Create(factory, batchCapacity: 5);

            AddKeys(dispatcher, 1, 2);

            // A partial batch is not started — nothing is assigned or emitted.
            Assert.Equal(0, factory.CreatedCount);
            Assert.Empty(Drain(dispatcher));
            Assert.Equal(0, factory.CreatedCount);
        }

        [Fact]
        public async Task PartialTail_NotStartedWhenSlotFrees()
        {
            var factory = new WarmingHelper.SyncJobFactory();
            await using var dispatcher = Create(factory, batchCapacity: 4, maxConcurrency: 1, maxQueued: 4);

            AddKeys(dispatcher, 1, 2, 3, 4); // A: full → started
            AddKeys(dispatcher, 5); // B: partial tail

            Assert.Equal(1, factory.CreatedCount);

            // A completes synchronously; the freed slot must NOT run the partial tail B.
            Assert.Equal(4, Drain(dispatcher).Count);
            Assert.Equal(1, factory.CreatedCount);

            // Filling the tail starts it as a full batch.
            AddKeys(dispatcher, 6, 7, 8);

            Assert.Equal(4, Drain(dispatcher).Count);
            Assert.Equal(2, factory.CreatedCount);
        }

        [Fact]
        public async Task NoCompletedHead_ReturnsFalse()
        {
            await using var dispatcher = Create(batchCapacity: 5);

            AddKeys(dispatcher, 1);

            Assert.False(dispatcher.NextResult());
        }

        [Fact]
        public async Task Empty_ReturnsFalse()
        {
            await using var dispatcher = Create();

            Assert.False(dispatcher.NextResult());
        }
    }
}
