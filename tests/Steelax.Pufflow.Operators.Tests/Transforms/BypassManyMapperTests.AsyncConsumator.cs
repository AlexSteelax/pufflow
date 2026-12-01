using Steelax.Pufflow.Operators.Transforms;
using Steelax.Pufflow.Sdk.Test;

namespace Steelax.Pufflow.Operators.Tests.Transforms;

public static partial class BypassManyMapperTests
{
    /// <summary>
    ///     Smoke tests for the asynchronous pull surface: <see cref="BypassManyMapper{TIn,TOut,TMapper}.AsyncConsumator"/>
    ///     is a mixin over the sync consumator (full coverage lives in <see cref="Consumator"/>).
    /// </summary>
    public sealed class AsyncConsumator
    {
        private static async Task<IReadOnlyList<int>> RunAsync<TMapper>(
            IEnumerable<int> input,
            TMapper mapper,
            FlowSource flow,
            CancellationToken cancellationToken)
            where TMapper : struct, IManyMapper<int, int>
        {
            flow
                .On(input).EmitAsyncConsumator()
                .Map().To<int>().UseMany(mapper)
                .Sink(out var queue);

            await flow.ExecuteAsync(cancellationToken);

            return queue.TakeAll(cancellationToken);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task ExpandsEachValueIntoMany_InOrder()
        {
            await using var flow = new FlowSource();
            var results = await RunAsync([1, 2, 3], new DoubleMapper(), flow, TestContext.Current.CancellationToken);

            Assert.Equal([1, 10, 2, 20, 3, 30], results);
        }

        [Fact(Timeout = TimeoutMs)]
        public async Task SingleValue_ExpandsMany_AfterReaderCompletes()
        {
            await using var flow = new FlowSource();
            var results = await RunAsync([1], new HundredMapper(), flow, TestContext.Current.CancellationToken);

            Assert.Equal(100, results.Count);
            Assert.Equal(Enumerable.Range(100, 100), results);
        }
    }
}
