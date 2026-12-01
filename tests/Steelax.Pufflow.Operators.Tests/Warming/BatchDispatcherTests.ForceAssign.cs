using System.Diagnostics.CodeAnalysis;
using Steelax.Pufflow.Operators.Warming;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Tests.Warming;

/// <summary>
///     Tests for <see cref="BatchDispatcher{TKey,TWarm,THasher}.ForceAssign" />: sealing and starting a
///     partially filled tail (the linger path) and the watermark-only edge case.
/// </summary>
public static partial class BatchDispatcherTests
{
    [SuppressMessage("ReSharper", "AccessToDisposedClosure")]
    public sealed class ForceAssign
    {
        [Fact]
        public async Task PartialTail_SealedAndStarted()
        {
            var factory = new WarmingHelper.SyncJobFactory();
            await using var dispatcher = Create(factory, batchCapacity: 5, maxConcurrency: 1, maxQueued: 2);

            AddKeys(dispatcher, 1, 2);
            Assert.Equal(0, factory.CreatedCount);

            Assert.True(dispatcher.ForceAssign());
            Assert.Equal(1, factory.CreatedCount);

            var results = Drain(dispatcher);

            Assert.Equal(
                [(WarmResult.KeyValuePair, 1, "W1", Watermark.Nothing), (WarmResult.KeyValuePair, 2, "W2", Watermark.From(20))],
                results);
        }

        [Fact(Timeout = 1_000)]
        public async Task BusyPool_ForcedTailStartsWhenSlotFrees()
        {
            var factory = new WarmingHelper.TcsJobFactory();
            await using var dispatcher = Create(factory, batchCapacity: 2, maxConcurrency: 1, maxQueued: 2);

            AddKeys(dispatcher, 1, 2); // A: full, occupies the only slot
            AddKeys(dispatcher, 3); // B: partial tail

            Assert.False(dispatcher.ForceAssign()); // slot is busy
            Assert.Single(factory.Source);

            factory.Source[0].SetResult();

            // Drain A (the head) — this also frees the slot; B is not started eagerly (it is still open).
            var drained = new List<int>();
            Assert.WaitUntil(() =>
            {
                while (dispatcher.NextResult())
                {
                    var state = dispatcher.GetResult(out var key, out _, out _);
                    drained.Add(key);
                }

                return drained.Count == 2;
            }, TestContext.Current.CancellationToken, "Expected the head batch A to be drained once its job completed.");

            Assert.Equal([1, 2], drained);
            Assert.Single(factory.Source);

            // The slot is free now — a forced pass starts the partial tail B.
            Assert.True(dispatcher.ForceAssign());
            Assert.Equal(2, factory.Source.Count);

            factory.Source[1].SetResult();

            var tail = new List<(WarmResult State, int Key, string? Value)>();
            Assert.WaitUntil(() =>
            {
                while (dispatcher.NextResult())
                {
                    var state = dispatcher.GetResult(out var key, out var value, out _);
                    tail.Add((state, key, value));
                }

                return tail.Count == 1;
            }, TestContext.Current.CancellationToken, "Expected the partial tail to be emitted once its job completed.");

            Assert.Equal([(WarmResult.KeyValuePair, 3, "W3")], tail);
        }

        [Fact]
        public async Task Empty_ReturnsFalse()
        {
            await using var dispatcher = Create();

            Assert.False(dispatcher.ForceAssign());
        }
    }
}
