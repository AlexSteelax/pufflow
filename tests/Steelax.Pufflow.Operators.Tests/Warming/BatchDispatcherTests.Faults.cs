using System.Diagnostics.CodeAnalysis;
using Steelax.Pufflow.Operators.Warming;

namespace Steelax.Pufflow.Operators.Tests.Warming;

/// <summary>
///     Tests for the fault and cancellation contract of
///     <see cref="BatchDispatcher{TKey,TWarm,THasher}" />: a head fault surfaces on the first access to its
///     results, and non-head faults stay deferred until the batch reaches the head.
/// </summary>
public static partial class BatchDispatcherTests
{
    [SuppressMessage("ReSharper", "AccessToDisposedClosure")]
    public sealed class Faults
    {
        [Fact]
        public async Task FaultedHead_SurfacesOnFirstAccess()
        {
            await using var dispatcher = Create(new WarmingHelper.FaultingJobFactory(), batchCapacity: 1);

            AddKeys(dispatcher, 1);

            var ex = Assert.Throws<InvalidOperationException>(() => dispatcher.NextResult());

            Assert.Equal("boom", ex.Message);
        }

        [Fact(Timeout = 1_000)]
        public async Task FaultedNonHead_DeferredUntilItBecomesHead()
        {
            var factory = new WarmingHelper.TcsJobFactory();
            await using var dispatcher = Create(factory, batchCapacity: 1, maxConcurrency: 2, maxQueued: 2);

            AddKeys(dispatcher, 1, 2);

            // B faults before A completes — the fault is deferred until B becomes the head.
            factory.Source[1].SetException(WarmingHelper.FaultingJobFactory.Boom);

            Assert.False(dispatcher.NextResult()); // A has not completed yet

            factory.Source[0].SetResult();

            // Drain A; the NextResult that then advances to B surfaces B's fault.
            var collected = new List<int>();
            var ex = default(InvalidOperationException);
            Assert.WaitUntil(() =>
            {
                try
                {
                    while (dispatcher.NextResult())
                    {
                        var state = dispatcher.GetResult(out var key, out _, out _);
                        collected.Add(key);
                    }
                }
                catch (InvalidOperationException caught)
                {
                    ex = caught;
                }

                return collected.Count == 1 && ex is not null;
            }, TestContext.Current.CancellationToken, "Expected the head batch A to be drained and B's fault to surface once it became the head.");

            Assert.Equal([1], collected);
            Assert.Equal("boom", ex!.Message);
        }

        [Fact]
        public async Task CanceledHead_SurfacesCancellation()
        {
            await using var dispatcher = Create(new WarmingHelper.CanceledJobFactory(), batchCapacity: 1);

            AddKeys(dispatcher, 1);

            Assert.ThrowsAny<OperationCanceledException>(() => dispatcher.NextResult());
        }
    }
}
