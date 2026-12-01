using System.Diagnostics.CodeAnalysis;
using Steelax.Pufflow.Operators.Warming;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Tests.Warming;

/// <summary>
///     Tests for the head-of-line (watermark-ordered) emission of
///     <see cref="BatchDispatcher{TKey,TWarm,THasher}" /> despite out-of-order job completion.
/// </summary>
public static partial class BatchDispatcherTests
{
    [SuppressMessage("ReSharper", "AccessToDisposedClosure")]
    public sealed class Ordering
    {
        [Fact(Timeout = 1_000)]
        public async Task EmitsHeadOfLine_DespiteOutOfOrderCompletion()
        {
            var factory = new WarmingHelper.TcsJobFactory();
            await using var dispatcher = Create(factory, batchCapacity: 1, maxConcurrency: 3, maxQueued: 3);

            AddKeys(dispatcher, 1, 2, 3);
            Assert.Equal(3, factory.Source.Count);

            // Complete C and B before A — the output is still strictly in order.
            factory.Source[2].SetResult();
            factory.Source[1].SetResult();

            Assert.False(dispatcher.NextResult()); // head A has not completed yet

            factory.Source[0].SetResult();

            var collected = new List<(WarmResult State, int Key, string? Value)>();
            Assert.WaitUntil(() =>
            {
                while (dispatcher.NextResult())
                {
                    var state = dispatcher.GetResult(out var key, out var value, out _);
                    collected.Add((state, key, value));
                }

                return collected.Count == 3;
            }, TestContext.Current.CancellationToken, "Expected all three batches to be emitted in order.");

            Assert.Equal([1, 2, 3], collected.Select(static r => r.Key));
            Assert.Equal(["W1", "W2", "W3"], collected.Select(static r => r.Value));
        }

        [Fact]
        public async Task Watermarks_AllRealPerBatch()
        {
            await using var dispatcher = Create(batchCapacity: 2, maxConcurrency: 2, maxQueued: 4);

            AddKeys(dispatcher, 1, 2, 3, 4);

            var results = Drain(dispatcher);

            // The covering watermark rides the final key of each batch (keys 2 and 4).
            Assert.Equal(4, results.Count);
            Assert.Equal(Watermark.Nothing, results[0].Watermark);
            Assert.Equal(Watermark.From(20), results[1].Watermark);
            Assert.Equal(Watermark.Nothing, results[2].Watermark);
            Assert.Equal(Watermark.From(40), results[3].Watermark);
        }

        [Fact(Timeout = 1_000)]
        public async Task ManyBatches_OutOfOrderCompletion_PreservesHeadOfLine()
        {
            const int batches = 10;
            var factory = new WarmingHelper.TcsJobFactory();
            await using var dispatcher = Create(factory, batchCapacity: 1, maxConcurrency: batches, maxQueued: batches);

            for (var i = 1; i <= batches; i++)
                Assert.True(dispatcher.TryAdd(i, Watermark.From(i * 10L)));

            Assert.Equal(batches, factory.Source.Count);

            // Complete all jobs in reverse order — the output is still strictly in order.
            for (var i = batches - 1; i >= 0; i--)
                factory.Source[i].SetResult();

            var collected = new List<int>();
            Assert.WaitUntil(() =>
            {
                while (dispatcher.NextResult())
                {
                    var state = dispatcher.GetResult(out var key, out _, out _);
                    collected.Add(key);
                }

                return collected.Count == batches;
            }, TestContext.Current.CancellationToken, "Expected all batches to be emitted in head-of-line order.");

            Assert.Equal(Enumerable.Range(1, batches), collected);
        }
    }
}
