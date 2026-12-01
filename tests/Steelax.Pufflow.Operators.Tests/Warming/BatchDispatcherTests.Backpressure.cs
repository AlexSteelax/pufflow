using Steelax.Pufflow.Operators.Warming;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Tests.Warming;

/// <summary>Tests for the addability/backpressure contract of <see cref="BatchDispatcher{TKey,TWarm,THasher}" />.</summary>
public static partial class BatchDispatcherTests
{
    public sealed class Backpressure
    {
        [Fact]
        public async Task InitiallyAddable()
        {
            await using var dispatcher = Create();

            Assert.True(dispatcher.TryAdd(1, Watermark.From(10)));
        }

        [Fact]
        public async Task PartialTail_RemainsAddable()
        {
            await using var dispatcher = Create(batchCapacity: 5);

            AddKeys(dispatcher, 1, 2);

            Assert.True(dispatcher.TryAdd(3, Watermark.From(30)));
        }

        [Fact]
        public async Task FullRingWithFullTail_Backpressure()
        {
            await using var dispatcher = Create(maxConcurrency: 1, maxQueued: 2, batchCapacity: 2);

            AddKeys(dispatcher, 1, 2, 3, 4);

            Assert.False(dispatcher.TryAdd(5, Watermark.From(50)));
        }

        [Fact]
        public async Task Drain_RestoresAddability()
        {
            await using var dispatcher = Create(maxConcurrency: 1, maxQueued: 2, batchCapacity: 2);

            AddKeys(dispatcher, 1, 2, 3, 4);
            Assert.False(dispatcher.TryAdd(5, Watermark.From(50)));

            Drain(dispatcher);

            Assert.True(dispatcher.TryAdd(5, Watermark.From(50)));
        }
    }
}
