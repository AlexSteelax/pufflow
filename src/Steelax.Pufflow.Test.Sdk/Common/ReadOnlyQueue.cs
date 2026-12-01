using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using JetBrains.Annotations;

namespace Steelax.Pufflow.Sdk.Test.Common;

/// <summary>
/// 
/// </summary>
/// <typeparam name="T"></typeparam>
[PublicAPI]
public sealed class ReadOnlyQueue<T> : IDisposable
{
    private readonly BlockingCollection<T> _queue = new();
    
    internal void Enqueue(T item, CancellationToken cancellationToken) => _queue.Add(item, cancellationToken);
    
    internal void Complete() => _queue.CompleteAdding();
    
    /// <summary>
    /// 
    /// </summary>
    public bool IsCompleted => _queue.IsCompleted;
    
    /// <summary>
    ///     Drains the queue until it is completed and empty. Safe for concurrent consumption: a pending take that
    ///     observes the collection completing while empty is treated as end-of-stream.
    /// </summary>
    /// <param name="cancellationToken"></param>
    /// <returns>The drained items in order.</returns>
    public IReadOnlyList<T> TakeAll(CancellationToken cancellationToken)
    {
        var items = new List<T>();

        while (true)
        {
            try
            {
                items.Add(_queue.Take(cancellationToken));
            }
            catch (InvalidOperationException)
            {
                // Completed and drained while the take was pending — the stream is over.
                break;
            }
        }

        return items;
    }

    /// <summary>
    ///     Consumes the queue incrementally: each awaited element blocks until one is enqueued or the queue
    ///     completes (end-of-stream). Intended for infinite sources where a bounded drain must happen while
    ///     the pipeline is still running. One consumer per queue is expected — concurrent consuming
    ///     enumerables would split the items between them.
    /// </summary>
    /// <param name="cancellationToken"></param>
    /// <returns>The queue items in order, one per iteration.</returns>
    public async IAsyncEnumerable<T> GetConsumingEnumerable(
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        while (true)
        {
            T item;

            try
            {
                item = _queue.Take(cancellationToken);
            }
            catch (InvalidOperationException)
            {
                // Completed and drained while the take was pending — the stream is over.
                yield break;
            }

            yield return item;
        }
    }

    /// <summary>
    /// 
    /// </summary>
    public void Dispose()
    {
        _queue.Dispose();
    }
}
