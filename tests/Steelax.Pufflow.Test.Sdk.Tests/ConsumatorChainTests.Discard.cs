using Steelax.Pufflow.Sdk.Test;

namespace Steelax.Pufflow.Test.Sdk.Tests;

public static partial class ConsumatorChainTests
{
    public sealed class Discard
    {
        private const int TimeoutMs = 5_000;

        [Fact(Timeout = TimeoutMs)]
        public async Task Sink_CompletesPipeline()
        {
            await using var flow = new FlowSource();

            flow.On(Enumerable.Range(1, 10)).EmitConsumator().Sink();

            await flow.ExecuteAsync(TestContext.Current.CancellationToken);
        }
    }
}
