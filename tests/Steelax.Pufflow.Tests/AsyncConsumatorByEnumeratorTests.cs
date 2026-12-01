using System.Diagnostics.CodeAnalysis;
using System.Threading.Channels;

namespace Steelax.Pufflow.Tests;

// ReSharper disable AccessToDisposedClosure

/// <summary>
///     Black-box tests for <see cref="AsyncConsumatorByEnumerator{T}"/>: a non-blocking
///     <see cref="IAsyncEnumerator{T}"/> adapted into an <see cref="IAsyncConsumator{T}"/>. Sources are
///     instance-level (no SDK surface, no <c>FlowSource</c>): the enumerator comes from a channel or a
///     hand-rolled fake. The adapter registers the supplied token itself, so a canceled test token
///     completes the stream and no test can hang.
/// </summary>
public static partial class AsyncConsumatorByEnumeratorTests
{
    private const int TimeoutMs = 1_000;

    private static (ChannelWriter<int> Channel, AsyncConsumatorByEnumerator<int> Consumator) Create(CancellationToken token)
    {
        var channel = Channel.CreateUnbounded<int>();
        var enumerator = channel.Reader
            .ReadAllAsync(TestContext.Current.CancellationToken)
            .GetAsyncEnumerator(TestContext.Current.CancellationToken);
        var consumator = new AsyncConsumatorByEnumerator<int>(enumerator, token);
        return (channel, consumator);
    }

    /// <summary>
    /// Creates a consumator over a channel whose enumerator observes <paramref name="enumeratorToken"/>,
    /// while the consumator's completion contract observes <paramref name="consumatorToken"/>.
    /// </summary>
    private static AsyncConsumatorByEnumerator<int> CreateFromChannel(Channel<int> channel, CancellationToken enumeratorToken, CancellationToken consumatorToken)
    {
        var enumerator = channel.Reader
            .ReadAllAsync(enumeratorToken)
            .GetAsyncEnumerator(enumeratorToken);

        return new AsyncConsumatorByEnumerator<int>(enumerator, consumatorToken);
    }

    [SuppressMessage("Performance", "CA1859")]
    private static async Task<(int Spins, int Waiters, IReadOnlyCollection<int> Result)> ConsumeAllAsync(IAsyncConsumator<int> consumator)
    {
        var result = new List<int>();
        var spins = 0;
        var waiters = 0;

        while (true)
        {
            spins++;

            if (consumator.TryRead(out var value))
            {
                result.Add(value);
                continue;
            }

            waiters++;

            if (!await consumator.WaitToReadAsync())
                break;
        }

        return (spins, waiters, result);
    }

    private static async Task WriteManyAsync(ChannelWriter<int> writer, int count, int delay)
    {
        var timer = delay > 0
            ? new PeriodicTimer(TimeSpan.FromMilliseconds(delay))
            : null;

        try
        {
            foreach (var value in Enumerable.Range(1, count))
            {
                if (timer is not null)
                    await timer.WaitForNextTickAsync();

                writer.TryWrite(value);
            }
        }
        finally
        {
            timer?.Dispose();
            writer.TryComplete();
        }
    }

    /// <summary>An enumerator that immediately ends the stream and tracks disposal.</summary>
    private sealed class TrackingEnumerator(Action onDispose) : IAsyncEnumerator<int>
    {
        public int Current => 0;

        public ValueTask<bool> MoveNextAsync() => ValueTask.FromResult(false);

        public ValueTask DisposeAsync()
        {
            onDispose.Invoke();
            return ValueTask.CompletedTask;
        }
    }

    /// <summary>An enumerator whose move faults with the supplied exception.</summary>
    private sealed class FaultingEnumerator(Exception error) : IAsyncEnumerator<int>
    {
        public int Current => default;

        public ValueTask<bool> MoveNextAsync() => ValueTask.FromException<bool>(error);

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
