using Steelax.Pufflow.Operators.Transforms;
using Steelax.Pufflow.Sdk.Test;

namespace Steelax.Pufflow.Operators.Tests.Transforms;

public static partial class BypassMapperTests
{
    /// <summary>
    ///     Smoke tests for the asynchronous push surface: <c>AsyncProducator</c> is a mixin over the sync
    ///     producator (full coverage lives in <see cref="Producator"/>).
    /// </summary>
    public sealed class AsyncProducator
    {
        private static async Task<IReadOnlyList<int>> RunAsync<TMapper>(
            IEnumerable<int> input,
            TMapper mapper,
            FlowSource flow,
            CancellationToken cancellationToken)
            where TMapper : struct, IMapper<int, int>
        {
            flow
                .On(input).EmitAsyncProducator()
                .Map().To<int>().Use(mapper)
                .Sink(out var queue);

            await flow.ExecuteAsync(cancellationToken);

            return queue.TakeAll(cancellationToken);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task ProjectsEachElementInOrder()
        {
            await using var flow = new FlowSource();
            var results = await RunAsync([1, 2, 3, 4, 5], new TimesTenMapper(), flow, TestContext.Current.CancellationToken);

            Assert.Equal([10, 20, 30, 40, 50], results);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task EmptySource_YieldsNothing()
        {
            await using var flow = new FlowSource();
            var results = await RunAsync([], new IdentityMapper(), flow, TestContext.Current.CancellationToken);

            Assert.Empty(results);
        }
    }
}
