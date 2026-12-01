using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Tests;

/// <summary>
///     Black-box tests for <see cref="AsyncEnumeratorByConsumator{T}"/>: a standard .NET asynchronous
///     enumerator adapted over an <see cref="IAsyncConsumator{T}"/>. Sources are driven by a bounded
///     <see cref="NotifiedChannel{T}"/> so the tests stay at the instance level (no SDK surface, no
///     <c>FlowSource</c>) and exercise real backpressure and readiness semantics.
/// </summary>
public static partial class AsyncEnumeratorByConsumatorTests
{
    private const int TimeoutMs = 1_000;

    private static (NotifiedChannel<int>.ChannelWriter Writer, AsyncEnumeratorByConsumator<int> Enumerator) Create(int capacity = 1, bool canNotify = true)
    {
        var channel = new NotifiedChannel<int>(capacity);
        var enumerator = new AsyncEnumeratorByConsumator<int>(channel.GetReader(canNotify));
        return (channel.GetWriter(), enumerator);
    }

    /// <summary>A consumator whose read faults immediately.</summary>
    private sealed class ThrowingConsumator(Exception error) : IAsyncConsumator<int>
    {
        public bool TryRead(out int item) => throw error;

        public bool IsCompleted => false;

        public ValueTask<bool> WaitToReadAsync() => ValueTask.FromResult(true);
    }

    private static CancellationTokenRegistration AttachWatchDog<T>(NotifiedChannel<T>.ChannelWriter writer, CancellationToken token)
    {
        return token.Register(() => writer.TryComplete(new OperationCanceledException(token)));
    }
}
