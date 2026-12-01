using Steelax.Pufflow.Operators.Warming;

namespace Steelax.Pufflow.Operators.Tests.Warming;

/// <summary>Tests for the disposal contract of <see cref="BatchDispatcher{TKey,TWarm,THasher}" />.</summary>
public static partial class BatchDispatcherTests
{
    public sealed class Disposal
    {
        [Fact(Timeout = 1_000)]
        public async Task DisposeAsync_CancelsRunningJob_AndCompletes()
        {
            var factory = new WarmingHelper.TcsJobFactory();
            var dispatcher = Create(factory, batchCapacity: 1, maxConcurrency: 1, maxQueued: 2);

            AddKeys(dispatcher, 1);

            // The job is suspended on an unresolved TCS; DisposeAsync must cancel it and not hang.
            Assert.False(factory.Source[0].Task.IsCompleted);

            await dispatcher.DisposeAsync().AsTask().WaitAsync(TestContext.Current.CancellationToken);
        }

        [Fact(Timeout = 1_000)]
        public async Task DisposeAsync_FaultedInFlight_DoesNotThrow()
        {
            var factory = new WarmingHelper.TcsJobFactory();
            var dispatcher = Create(factory, batchCapacity: 1, maxConcurrency: 1, maxQueued: 2);

            AddKeys(dispatcher, 1);
            factory.Source[0].SetException(WarmingHelper.FaultingJobFactory.Boom);

            await dispatcher.DisposeAsync().AsTask().WaitAsync(TestContext.Current.CancellationToken);
        }
    }
}
