using System.Diagnostics.CodeAnalysis;
using System.Threading.Channels;
using JetBrains.Annotations;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Sdk.Test.Common;

/// <summary>
///     A manually driven bounded carrier stream for tests: values are pushed into the channel with
///     backpressure (<c>EnqueueAsync</c>) and consumed through <see cref="ReadAllAsync"/> / 
///     <see cref="ReadAllValuesAsync"/>. When <paramref name="hold"/> is enabled, every pushed carrier is also recorded
///     and can be retrieved as the input specification via <see cref="Snapshot"/> / <see cref="SnapshotValues"/>
///     (an <see cref="InvalidOperationException"/> is thrown otherwise, so a missing recording never looks like an
///     empty input).
/// </summary>
/// <param name="capacity">The bounded channel capacity (backpressure point).</param>
/// <param name="hold">Whether to record the pushed carriers for later inspection.</param>
/// <param name="cancellationToken">The test-wide cancellation token.</param>
/// <typeparam name="T">The carried value type.</typeparam>
[PublicAPI]
public sealed class ManualSeq<T>(int capacity, bool hold, CancellationToken cancellationToken)
{
    private readonly Channel<Carrier<T>> _queue = Channel.CreateBounded<Carrier<T>>(new BoundedChannelOptions(capacity)
    {
        SingleReader = true,
        SingleWriter = true
    });
    private readonly Queue<Carrier<T>>? _heldQueue = hold ? new Queue<Carrier<T>>() : null;

    /// <summary>Pushes a value-bearing carrier with the given watermark (backpressure applies).</summary>
    /// <param name="item">The carried value.</param>
    /// <param name="watermark">The raw watermark to attach, or <see cref="Watermark.NothingValue"/>.</param>
    public async ValueTask EnqueueAsync(T item, long watermark = Watermark.NothingValue)
    {
        var carrier = new Carrier<T>(item, Watermark.From(watermark));
        await _queue.Writer.WriteAsync(carrier, cancellationToken);
        _heldQueue?.Enqueue(carrier);
    }

    /// <summary>Pushes a bare progress carrier with the given watermark (backpressure applies).</summary>
    /// <param name="watermark">The raw watermark to attach.</param>
    public async ValueTask EnqueueAsync(long watermark)
    {
        var carrier = new Carrier<T>(Watermark.From(watermark));
        await _queue.Writer.WriteAsync(carrier, cancellationToken);
        _heldQueue?.Enqueue(carrier);
    }
    
    /// <summary>Completes (or faults) the writer side.</summary>
    /// <param name="ex">The completion exception, or <see langword="null"/> for a normal completion.</param>
    public void Complete(Exception? ex = null) => _queue.Writer.TryComplete(ex);

    /// <summary>The carriers as consumed by the pipeline.</summary>
    /// <returns>The channel-read sequence.</returns>
    public IAsyncEnumerable<Carrier<T>> ReadAllAsync()
    {
        return _queue.Reader
            .ReadAllAsync(cancellationToken);
    }

    /// <summary>The values of the carriers as consumed by the pipeline (bare carriers are skipped).</summary>
    /// <returns>The value sequence.</returns>
    public IAsyncEnumerable<T> ReadAllValuesAsync()
    {
        return _queue.Reader
            .ReadAllAsync(cancellationToken)
            .Where(static s => s.HasValue)
            .Select(static s => s.Value);
    }

    /// <summary>The recorded carriers — the input specification. Requires the sequence to be created with <c>hold</c>.</summary>
    /// <returns>The recorded carriers in push order.</returns>
    /// <exception cref="InvalidOperationException">Thrown when the sequence was created without <c>hold</c>.</exception>
    public IReadOnlyList<Carrier<T>> Snapshot()
    {
        if (_heldQueue is null)
            ThrowHeldUnset();
        
        return _heldQueue.ToList();
    }

    /// <summary>The recorded values — the input specification. Requires the sequence to be created with <c>hold</c>.</summary>
    /// <returns>The recorded values in push order (bare carriers are skipped).</returns>
    /// <exception cref="InvalidOperationException">Thrown when the sequence was created without <c>hold</c>.</exception>
    public IReadOnlyList<T> SnapshotValues()
    {
        if (_heldQueue is null)
            ThrowHeldUnset();
        
        return _heldQueue
            .Where(static s => s.HasValue)
            .Select(static s => s.Value)
            .ToList();
    }
    
    [DoesNotReturn]
    private static void ThrowHeldUnset() => throw new InvalidOperationException("ManualSeq was created without hold — the pushed carriers are not recorded.");
}
