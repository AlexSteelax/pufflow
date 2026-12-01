using Steelax.Pufflow.Sdk.Test;

namespace Steelax.Pufflow.Tests.Transitions;

/// <summary>
///     Black-box tests for the enumerator↔consumator transitions: the minimal
///     <see cref="TestFlowTransition{T}"/> identity blocks crossed over the generator's adapter wrappers
///     (<c>AsyncEnumeratorByConsumator</c> / <c>AsyncConsumatorByEnumerator</c>). Identity is deliberate —
///     these tests verify the transition wiring, not the SDK map blocks.
/// </summary>
public class EnumeratorTests
{
    [Fact(Timeout = 2000)]
    public async Task ConsumatorToEnumerator_ProducesExpectedResults()
    {
        await using var flow = new FlowSource();

        flow
            .On(Enumerable.Range(1, 5)).EmitAsyncConsumator()
            .Next(TestFlowTransition<int>.AsyncEnumerator.Configure())
            .Sink(out var queue);

        await flow.ExecuteAsync(TestContext.Current.CancellationToken);

        Assert.Equal(Enumerable.Range(1, 5), queue.TakeAll(TestContext.Current.CancellationToken));
    }

    [Fact(Timeout = 2000)]
    public async Task EnumeratorToConsumator_ProducesExpectedResults()
    {
        await using var flow = new FlowSource();

        flow
            .On(Enumerable.Range(1, 5)).EmitAsyncEnumerator()
            .Next(TestFlowTransition<int>.AsyncConsumator.Configure())
            .Sink(out var queue);

        await flow.ExecuteAsync(TestContext.Current.CancellationToken);

        Assert.Equal(Enumerable.Range(1, 5), queue.TakeAll(TestContext.Current.CancellationToken));
    }
}
