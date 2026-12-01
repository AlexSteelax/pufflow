using System.Runtime.CompilerServices;
using Steelax.Pufflow.Progress;
using Steelax.Toolkit.HighPerformance.Concurrency.Primitives;
using Steelax.Toolkit.HighPerformance.Primitives;

namespace Steelax.Pufflow.Operators.Warming;

/// <summary>
///     Coordinates bounded concurrent warming of key batches with strict (head-of-line) emission.
/// </summary>
/// <typeparam name="TKey">The key type used to partition the stream for warming.</typeparam>
/// <typeparam name="TWarm">The warming data type produced by an <see cref="IAsyncJob{TKey,TWarm}" />.</typeparam>
/// <typeparam name="THasher">The hasher used by the batches' reusable result buffers.</typeparam>
/// <remarks>
///     <para>
///         Keys are appended into fixed-capacity batches (a <see cref="JobDescriptor{TKey,TWarm,THasher}" />).
///         A batch is <em>open</em> until it is full (the descriptor seals itself) or explicitly forced to run
///         (<see cref="ForceAssign" />); only the tail batch may be open — every earlier batch is sealed and
///         eligible to run. Sealed batches are handed to warming jobs in strict order on a bounded pool of
///         concurrent workers (<see cref="BitTaskAny" />, at most <c>maxConcurrency</c>), while the batches
///         themselves wait in a bounded ring (<c>maxQueued</c>).
///     </para>
///     <para>
///         Results are consumed through a pull iterator (<see cref="NextResult" /> / <see cref="GetResult" />):
///         the head batch is drained strictly in order, and once its enumerator is exhausted the batch is
///         acknowledged and recycled automatically — the acknowledgement can never precede the full consumption
///         of the results, so a consumer parked on backpressure between iterations loses no position. A batch
///         fault surfaces on the first access to its results (fail-fast at the head); non-head faults stay
///         deferred until the batch reaches the head, which preserves watermark monotonicity.
///     </para>
///     <para>
///         All members are intended to be called from a single consumer loop (the warming processor); no
///         synchronization is provided.
///     </para>
/// </remarks>
internal sealed class BatchDispatcher<TKey, TWarm, THasher> : IAsyncDisposable
    where THasher : struct, IHashProvider<TKey>
{
    private readonly CancellationTokenSource _cts;

    private RingBuffer<JobDescriptor<TKey, TWarm, THasher>> _queue;
    private JobDescriptor<TKey, TWarm, THasher>? _head;
    private JobDescriptor<TKey, TWarm, THasher>? _tail;
    private int _assigned;

    private readonly IJobFactory<TKey, TWarm> _jobFactory;
    private readonly BitTaskAny _taskAny;

    private readonly JobPool _jobPool;
    private readonly int _batchCapacity;

    /// <summary>Initializes a new dispatcher with a bounded ring of reusable batches and a bounded job pool.</summary>
    /// <param name="batchCapacity">The maximum number of keys per warming batch.</param>
    /// <param name="maxConcurrency">The maximum number of concurrently running jobs (validated by <see cref="BitTaskAny" />).</param>
    /// <param name="maxQueued">The maximum number of batches buffered in the ring.</param>
    /// <param name="pooledJobsRatio">The pool size ratio (<c>maxQueued * ratio</c>) for recycling completed batches.</param>
    /// <param name="jobFactory">Factory used to create warming jobs.</param>
    /// <param name="globalCancel">An optional token linked into the dispatcher's cancellation.</param>
    /// <exception cref="ArgumentOutOfRangeException">
    ///     Thrown when <paramref name="batchCapacity" /> or <paramref name="maxConcurrency" /> is not positive,
    ///     <paramref name="maxQueued" /> is less than 1, or <paramref name="pooledJobsRatio" /> is outside
    ///     <c>[0, 1]</c>.
    /// </exception>
    public BatchDispatcher(
        int batchCapacity,
        int maxConcurrency,
        int maxQueued,
        float pooledJobsRatio,
        IJobFactory<TKey, TWarm> jobFactory,
        CancellationToken globalCancel = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchCapacity);

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxConcurrency);

        ArgumentOutOfRangeException.ThrowIfLessThan(maxQueued, 1);

        ArgumentOutOfRangeException.ThrowIfNegative(pooledJobsRatio);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(pooledJobsRatio, 1);

        _cts = CancellationTokenSource.CreateLinkedTokenSource(globalCancel);
        _queue = new RingBuffer<JobDescriptor<TKey, TWarm, THasher>>(maxQueued);
        _taskAny = new BitTaskAny(() => OnAnyReady?.Invoke(), maxConcurrency);
        _jobPool = new JobPool(int.CreateSaturating(maxQueued * pooledJobsRatio));
        _jobFactory = jobFactory;
        _batchCapacity = batchCapacity;
        _head = null;
        _tail = null;
        _assigned = 0;
    }

    /// <summary>Raised when a warming job completes, so a consumer can wake and drain the results.</summary>
    [PublicAPI]
    public event Action? OnAnyReady;

    /// <summary>Indicates whether the dispatcher has batches in flight or completed work left.</summary>
    [PublicAPI]
    public bool HasAnyJob
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _queue.Count != 0 || _taskAny.Count != 0;
    }

    /// <summary>
    ///     Appends a key (with its watermark) to the current open batch, creating one when needed, and tries to
    ///     start the batch if the append sealed it.
    /// </summary>
    /// <param name="key">The key to append.</param>
    /// <param name="watermark">The key's watermark; the batch keeps the maximum.</param>
    /// <returns><see langword="true" /> when the key was accepted; <see langword="false" /> on backpressure (the ring is full and the tail is sealed).</returns>
    /// <remarks>
    ///     The append may seal the batch (it reached full capacity); the dispatcher then tries to start it right
    ///     away — additional conditions (order, free job slot) are checked inside <see cref="GraceAssignOpen" />.
    /// </remarks>
    [PublicAPI]
    public bool TryAdd(TKey key, Watermark watermark)
    {
        if (GetOpen() is not { } job)
            return false;

        job.Append(key, watermark);

        // The batch may have just filled — try to start it for warming right away.
        GraceAssignOpen(job);

        return true;
    }

    /// <summary>
    ///     Returns the current iterator iteration of the in-order head batch: the key, the warm value (valid
    ///     only for <see cref="WarmResult.KeyValuePair" />) and the covering watermark, which is delivered with
    ///     the final iteration.
    /// </summary>
    /// <param name="key">The current key; valid for <see cref="WarmResult.KeyOnly" /> and <see cref="WarmResult.KeyValuePair" />.</param>
    /// <param name="value">The warm value; valid only for <see cref="WarmResult.KeyValuePair" />.</param>
    /// <param name="watermark">
    ///     The covering watermark, delivered with the last key iteration (or a
    ///     <see cref="WarmResult.WatermarkOnly" /> iteration of an empty batch); <see cref="Watermark.Nothing" />
    ///     otherwise.
    /// </param>
    /// <returns>The kind of the current iteration (<see cref="WarmResult" />).</returns>
    /// <remarks>
    ///     Must be called after a successful <see cref="NextResult" />. Delegates to the head batch's cached
    ///     iteration; before the first <see cref="NextResult" /> it returns <see cref="WarmResult.Undefined" />
    ///     with default values.
    /// </remarks>
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public WarmResult GetResult(out TKey? key, out TWarm? value, out Watermark watermark)
    {
        // Reading from a not-yet-completed batch is safe: its enumerator has not produced an iteration yet.
        if (GetInOrder() is { } job)
            return job.GetResult(out key, out value, out watermark);

        key = default!;
        value = default;
        watermark = default;

        return WarmResult.Undefined;
    }

    /// <summary>
    ///     Advances the result iterator to the next iteration of the in-order head batch, or returns
    ///     <see langword="false" /> when there is nothing ready.
    /// </summary>
    /// <returns>
    ///     <see langword="true" /> when an iteration is available (read it via <see cref="GetResult" />);
    ///     otherwise, <see langword="false" />.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    ///     Rethrown when the head batch's job faulted — the original exception surfaces on the first access to
    ///     its results.
    /// </exception>
    /// <remarks>
    ///     When the current head batch's enumerator is exhausted, the batch is acknowledged automatically
    ///     (<see cref="CompleteInOrder" />: dequeued, recycled into the pool), the next sealed batches are
    ///     assigned, and the iterator advances to the next completed head. A consumer parked on backpressure
    ///     between iterations loses no position: the acknowledgement happens only after the last iteration has
    ///     been pulled.
    /// </remarks>
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool NextResult()
    {
        TryNext:

        if (GetInOrder() is not { } job)
            return false;

        if (!job.IsCompleted)
            return false;

        if (job.NextResult())
            return true;

        // The head batch is exhausted — acknowledge and recycle it.
        CompleteInOrder();

        // Free job slots may have appeared; start the next sealed batches in order.
        AssignAllSealedInOrder();

        // Advance to the next completed head, if any.
        goto TryNext;
    }

    /// <summary>
    ///     Force-seals the current open tail batch and tries to start it even while partially filled. Used to
    ///     flush a stalled or exhausted stream (the linger path) without waiting for full capacity.
    /// </summary>
    /// <returns>
    ///     <see langword="true" /> when the tail was started; <see langword="false" /> when there is no open tail
    ///     or it could not be started (a job slot is busy, or earlier batches still precede it).
    /// </returns>
    /// <remarks>
    ///     Subsequent keys after a forced assignment go to a fresh batch. Carries no guarantee when the job pool
    ///     is busy — the call is a best-effort start subject to the same order and capacity conditions as any
    ///     other assignment.
    /// </remarks>
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool ForceAssign()
    {
        return _tail is not null && GraceAssignOpen(_tail, true);
    }

    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void CompactPool()
    {
        if (_queue.Count == 0 && _taskAny.Count == 0)
            _jobPool.Clear();
    }

    /// <summary>
    ///     Tears down the dispatcher: disposes the pooled (already completed) batches, cancels and awaits the
    ///     in-flight jobs and disposes the live ring batches.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        _jobPool.Clear();

        await _cts.CancelAsync();

        while (_queue.TryDequeue(out var job))
            await job.DisposeAsync();

        _tail = null;
        _head = null;
    }

    /// <summary>
    ///     Starts every sealed batch that is not yet assigned, in order from the head, while job slots are free.
    ///     A partially filled (still open) tail is never started here — it is left for a later
    ///     <see cref="TryAdd(TKey,Watermark)" /> fill or <see cref="ForceAssign" />.
    /// </summary>
    /// <remarks>
    ///     <c>ClearAllReady</c> is called aggressively before each assignment so a job that completed
    ///     synchronously releases its slot immediately; the call has a fast path, so the overhead is minimal.
    ///     The unassigned sealed batches are always contiguous from the frontier, and only the tail can be open,
    ///     so stopping at the first open batch is correct.
    /// </remarks>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void AssignAllSealedInOrder()
    {
        while (true)
        {
            // Free completed slots so a synchronously completed job releases its slot right away.
            _taskAny.ClearAllReady();

            if (!_taskAny.CanAdd)
                return;

            if (_assigned == _queue.Count)
                break;

            var job = _queue[_assigned];

            // The tail is the only batch that may still be open; everything before it is sealed. Stop at it.
            if (!job.IsSealed)
                break;

            // The invariant that the frontier is never assigned is maintained by the assignment logic itself;
            // this is a simplified check for tests.
            Debug.Assert(!job.IsAssigned);

            var task = job.RunJob(_jobFactory, _cts.Token);
            _taskAny.Insert(task);
            _assigned++;
        }
    }

    /// <summary>
    ///     Acknowledges the completed head batch: dequeues it, returns it to the pool and rewinds the in-order
    ///     cursor. The results must already have been fully consumed via <see cref="NextResult" />.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void CompleteInOrder()
    {
        if (_head is null)
            return;

        // Simplified internal-invariant checks (the logic guarantees these).
        Debug.Assert(_head.IsCompleted);
        Debug.Assert(_assigned > 0, "A completed head must have been assigned.");

        _queue.TryDequeue(out var job);

        Debug.Assert(job == _head);

        // Recycle the completed batch through the pool.
        _jobPool.Return(_head);
        _assigned--;
        _head = null;
    }

    /// <summary>
    ///     Returns the current in-order head batch (the front of the ring), caching it in <c>_head</c> until it
    ///     is acknowledged. <see langword="null" /> when the ring is empty.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private JobDescriptor<TKey, TWarm, THasher>? GetInOrder()
    {
        return _queue.Count == 0
            ? null
            : _head ??= _queue.Peek();
    }

    /// <summary>
    ///     Returns the current open batch to receive keys, creating one when needed, or <see langword="null" />
    ///     on backpressure (the tail is sealed and the ring is full).
    /// </summary>
    /// <remarks>
    ///     When the ring is empty a fresh batch is written into the freed slot and becomes both the head and the
    ///     tail (<see cref="RingBuffer{T}.EnqueueOverwrite" /> is used because the write position already points
    ///     at the slot vacated by the last acknowledgement). When the tail is sealed and the ring has room, a new
    ///     batch is appended and becomes the tail. The cached <c>_tail</c> is intentionally never cleared: its
    ///     validity is guarded by the ring count, not by the field itself.
    /// </remarks>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private JobDescriptor<TKey, TWarm, THasher>? GetOpen()
    {
        // An empty ring needs a fresh open batch.
        if (_queue.Count == 0)
        {
            Debug.Assert(_queue.Capacity > 0);

            var job = _jobPool.Get() ?? new JobDescriptor<TKey, TWarm, THasher>(_batchCapacity);

            // The vacated slot is simply overwritten; effectively a new element is appended.
            _queue.EnqueueOverwrite(job);

            return _head = _tail = job;
        }

        Debug.Assert(_tail is not null);

        if (!_tail.IsSealed)
            return _tail;

        if (_queue.Count == _queue.Capacity)
            return null;

        {
            var job = _jobPool.Get() ?? new JobDescriptor<TKey, TWarm, THasher>(_batchCapacity);

            // Unconditionally succeeds: the ring has room (checked above).
            _ = _queue.TryEnqueue(job);

            return _tail = job;
        }
    }

    /// <summary>
    ///     Tries to start a sealed batch on the job pool, preserving order.
    /// </summary>
    /// <param name="job">The batch to start.</param>
    /// <param name="forced">
    ///     Allows starting a still-open batch — used by <see cref="ForceAssign" /> to flush a partial tail.
    /// </param>
    /// <returns><see langword="true" /> when the batch was started; otherwise, <see langword="false" />.</returns>
    /// <remarks>
    ///     The batch is started only when it is the next unassigned batch (there is exactly one unassigned batch
    ///     left, i.e. <c>_assigned + 1 == _queue.Count</c>) and a job slot is free — earlier batches always have
    ///     priority.
    /// </remarks>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool GraceAssignOpen(JobDescriptor<TKey, TWarm, THasher> job, bool forced = false)
    {
        // Nothing to do for a still-open batch (unless forced).
        if (!(job.IsSealed || forced))
            return false;

        // If the batch is not the only unassigned one, earlier batches must start first.
        if (_assigned + 1 != _queue.Count)
            return false;

        _taskAny.ClearAllReady();

        // If no job slot can be taken, nothing to do.
        if (!_taskAny.CanAdd)
            return false;

        var task = job.RunJob(_jobFactory, _cts.Token);
        _taskAny.Insert(task);
        _assigned++;

        return true;
    }

    /// <summary>
    ///     A bounded pool of completed (drained) <see cref="JobDescriptor{TKey,TWarm,THasher}" /> batches awaiting
    ///     reuse. Batches are returned without being reset — <see cref="Get" /> recycles them on the way out.
    /// </summary>
    private readonly struct JobPool(int capacity)
    {
        private readonly Stack<JobDescriptor<TKey, TWarm, THasher>> _jobPool = new(capacity);

        /// <summary>Returns a completed batch to the pool, disposing it when the pool is at capacity.</summary>
        [PublicAPI]
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Return(JobDescriptor<TKey, TWarm, THasher> job)
        {
            if (_jobPool.Count >= capacity)
            {
                job.Dispose();
                return;
            }

            _jobPool.Push(job);
        }

        /// <summary>Pops a pooled batch and recycles it for a new run, or returns <see langword="null" /> when the pool is empty.</summary>
        [PublicAPI]
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public JobDescriptor<TKey, TWarm, THasher>? Get()
        {
            if (!_jobPool.TryPop(out var job))
                return null;

            job.Recycle();
            return job;
        }

        /// <summary>Disposes every pooled batch. Only completed batches ever enter the pool, so disposal is synchronous.</summary>
        [PublicAPI]
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Clear()
        {
            // Pooled batches are always completed; disposing them directly is sufficient — nothing runs.
            while (_jobPool.TryPop(out var instance))
                instance.Dispose();
        }
    }
}
