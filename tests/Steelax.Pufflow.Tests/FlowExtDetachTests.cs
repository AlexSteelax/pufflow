using Steelax.Pufflow.Sdk.Test;

namespace Steelax.Pufflow.Tests;

/// <summary>
///     Black-box tests for the native terminal overloads <c>Detach()</c> that hand out the upstream pull
///     channel (sync and async) instead of terminating into a sink block.
/// </summary>
public class FlowExtDetachTests
{
    [Fact]
    public async Task Detach_OnSyncPullChain_ReturnsReaderDeliveringAllValues()
    {
        await using var flow = new FlowSource();

        flow.On(Enumerable.Range(1, 5)).EmitConsumator().Detach(out var reader);

        var runTask = flow.ExecuteAsync(TestContext.Current.CancellationToken);

        var actual = new List<int>();

        while (!reader.IsCompleted)
        {
            if (reader.TryRead(out var item))
                actual.Add(item);
            else
                await Task.Yield();
        }

        await runTask;

        Assert.Equal([1, 2, 3, 4, 5], actual);
    }

    [Fact]
    public async Task Detach_OnAsyncPullChain_ReturnsReaderDeliveringAllValues()
    {
        await using var flow = new FlowSource();

        flow.On(Enumerable.Range(1, 5)).EmitAsyncConsumator().Detach(out var reader);

        var runTask = flow.ExecuteAsync(TestContext.Current.CancellationToken);

        var actual = new List<int>();

        while (await reader.WaitToReadAsync())
        {
            if (reader.TryRead(out var item))
                actual.Add(item);
        }

        await runTask;

        Assert.Equal([1, 2, 3, 4, 5], actual);
    }

    [Fact]
    public async Task Detach_OnAsyncEnumeratorChain_ReturnsEnumeratorDeliveringAllValues()
    {
        await using var flow = new FlowSource();

        flow.On(Enumerable.Range(1, 5)).EmitAsyncEnumerator().Detach(out var enumerator);

        // The passive enumerator source registers no background process, so the test drives the pipeline
        // directly — ExecuteAsync would cancel the flow token and leave the stream empty.
        var actual = new List<int>();

        while (await enumerator.MoveNextAsync())
            actual.Add(enumerator.Current);

        await enumerator.DisposeAsync();

        Assert.Equal([1, 2, 3, 4, 5], actual);
    }
}
