using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Warming;

/// <summary>
///     A reusable key segment handed to a warming job: a fixed-capacity key buffer, the reusable result
///     buffer, the running job/task and a resumable enumerator over the completed results.
/// </summary>
/// <typeparam name="TKey">The key type used to partition the stream for warming.</typeparam>
/// <typeparam name="TWarm">The warming data type produced by an <see cref="IAsyncJob{TKey,TWarm}" />.</typeparam>
/// <typeparam name="THasher">The hasher used by the segment's reusable result buffer.</typeparam>
/// <remarks>
///     <para>
///         Keys are appended while the descriptor is open (<see cref="IsSealed" /> is <see langword="false" />);
///         appending the last key of the buffer seals the descriptor automatically. Sealing is permanent for the
///         current run: a sealed descriptor no longer accepts keys until <see cref="Recycle" /> resets it for
///         reuse.
///     </para>
///     <para>
///         Once a job is assigned (<see cref="RunJob" />) the descriptor is force-sealed and handed a snapshot of
///         its keys plus a write-only <see cref="ResultHolder{TKey,TWarm}" />. After the job completes, the
///         results are consumed through the resumable enumerator (<see cref="NextResult" /> /
///         <see cref="GetResult" />): each iteration yields a key (with its warm data when the job recorded one),
///         and the covering watermark is delivered with the final iteration (or as a standalone
///         <see cref="WarmResult.WatermarkOnly" /> iteration for an empty descriptor).
///     </para>
///     <para>
///         A job fault surfaces on the first enumerator access, after which the descriptor is disposed and the
///         exception is rethrown. Completed descriptors return to the pool through <see cref="Recycle" />; the
///         async <see cref="DisposeAsync" /> path is used during shutdown, when the job may still be running.
///     </para>
/// </remarks>
internal sealed class JobDescriptor<TKey, TWarm, THasher> : IAsyncDisposable, IDisposable
    where THasher : struct, IHashProvider<TKey>
{
    private readonly CelerityDictionary<TKey, TWarm, THasher> _results;

    private readonly TKey[] _keys;
    private Watermark _watermark;

    private int _count;
    private bool _sealed;

    #region Result enumerator

    private int _cursor = -1;
    private (TKey Key, TWarm Value, Watermark Watermark) _current;
    private WarmResult _state;

    #endregion

    private Task? _jobTask;
    private IDisposable? _job;

    /// <summary>Initializes a new, open descriptor with a fixed-capacity key and result buffer.</summary>
    /// <param name="capacity">The maximum number of keys the descriptor can hold.</param>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="capacity" /> is less than 1.</exception>
    public JobDescriptor(int capacity)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(capacity, 1);

        _results = new CelerityDictionary<TKey, TWarm, THasher>(capacity);
        _keys = new TKey[capacity];
        _watermark = Watermark.Nothing;
        _count = 0;
        _sealed = false;
    }

    /// <summary>Indicates whether the descriptor is sealed and no longer accepts keys.</summary>
    /// <remarks>
    ///     Becomes <see langword="true" /> when the key buffer is full or a job is assigned; reset to
    ///     <see langword="false" /> by <see cref="Recycle" />.
    /// </remarks>
    [PublicAPI]
    public bool IsSealed
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _sealed;
    }

    /// <summary>Indicates whether a job has been assigned to this descriptor (running or completed).</summary>
    [PublicAPI]
    public bool IsAssigned
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _jobTask is not null;
    }

    /// <summary>Indicates whether the assigned job has completed (success, fault or cancellation).</summary>
    [PublicAPI]
    public bool IsCompleted
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _jobTask is { IsCompleted: true };
    }

    /// <summary>
    ///     Appends a key (with its watermark) to the buffer. Seals the descriptor when the buffer becomes full.
    /// </summary>
    /// <param name="key">The key to append.</param>
    /// <param name="watermark">The key's watermark; the descriptor keeps the maximum.</param>
    /// <exception cref="InvalidOperationException">Thrown when the descriptor is sealed.</exception>
    /// <remarks>
    ///     The caller appends first and relies on the descriptor to seal itself at full capacity — no up-front
    ///     state check is needed. The buffer cannot overflow: the append that would exceed capacity is rejected
    ///     because the descriptor is already sealed by then.
    /// </remarks>
    [PublicAPI]
    public void Append(TKey key, Watermark watermark)
    {
        ThrowIfSealed(_sealed);

        if (watermark > _watermark)
            _watermark = watermark;

        _keys[_count++] = key;

        // Seal once the buffer is full.
        if (_count == _keys.Length)
            _sealed = true;
    }

    /// <summary>
    ///     Folds a watermark into the descriptor's covering watermark while it is still open. A no-op when the
    ///     covering watermark already advances beyond the given one.
    /// </summary>
    /// <param name="watermark">The newer watermark to fold in.</param>
    /// <exception cref="InvalidOperationException">Thrown when the descriptor is sealed.</exception>
    [PublicAPI]
    public void Append(Watermark watermark)
    {
        ThrowIfSealed(_sealed);

        if (watermark > _watermark)
            _watermark = watermark;
    }

    /// <summary>
    ///     Creates a job via the factory and starts it over a snapshot of the buffered keys, handing the job a
    ///     <see cref="ResultHolder{TKey,TWarm}" /> backed by the reusable result buffer.
    /// </summary>
    /// <param name="jobFactory">The factory used to create the job.</param>
    /// <param name="cancellationToken">Cancels the warming work.</param>
    /// <returns>The started warming task.</returns>
    /// <exception cref="InvalidOperationException">Thrown when a job has already been assigned.</exception>
    /// <remarks>
    ///     Force-seals the descriptor so no further keys can be appended while the job runs. An empty descriptor
    ///     completes immediately without creating a job (the fast path).
    /// </remarks>
    [PublicAPI]
    public Task RunJob(IJobFactory<TKey, TWarm> jobFactory, CancellationToken cancellationToken)
    {
        ThrowIfJobAssigned(_jobTask is not null);

        // Force-seal: once a job starts, the descriptor must not accept more keys.
        _sealed = true;

        // Fast path: an empty descriptor has nothing to warm.
        if (_count == 0)
            return _jobTask = Task.CompletedTask;

        var job = jobFactory.CreateAsyncJob();

        _job = job;

        // The job takes ownership of the key array for its lifetime, so hand it a snapshot of the buffered
        // keys (the descriptor's own buffer is reused across runs).
        var keys = new TKey[_count];
        _keys.AsSpan(0, _count).CopyTo(keys);

        return _jobTask = job.ExecuteAsync(keys, new ResultHolder<TKey, TWarm>(_results), cancellationToken);
    }

    /// <summary>
    ///     Returns the current enumerator iteration: the key, the warm value (valid only for
    ///     <see cref="WarmResult.KeyValuePair" />) and the covering watermark, which is delivered with the final
    ///     iteration.
    /// </summary>
    /// <param name="key">The current key; valid for <see cref="WarmResult.KeyOnly" /> and <see cref="WarmResult.KeyValuePair" />.</param>
    /// <param name="value">The warm value; valid only for <see cref="WarmResult.KeyValuePair" />.</param>
    /// <param name="watermark">
    ///     The covering watermark, delivered with the last key iteration (or a
    ///     <see cref="WarmResult.WatermarkOnly" /> iteration of an empty descriptor);
    ///     <see cref="Watermark.Nothing" /> otherwise.
    /// </param>
    /// <returns>The kind of the current iteration (<see cref="WarmResult" />).</returns>
    /// <remarks>
    ///     Must be called after a successful <see cref="NextResult" />; before the first call it returns
    ///     <see cref="WarmResult.Undefined" /> with default values. The watermark rides the final value iteration
    ///     because progress is independent of the carrier payload — it only matters that no value precedes its own
    ///     progress, which the current contract guarantees. The consumer may hold the watermark back until the
    ///     groups of the final key have been drained.
    /// </remarks>
    [PublicAPI]
    public WarmResult GetResult(out TKey? key, out TWarm? value, out Watermark watermark)
    {
        (key, value, watermark) = _current;
        return _state;
    }

    /// <summary>
    ///     Advances the result enumerator to the next iteration, or returns <see langword="false" /> when the
    ///     results are exhausted.
    /// </summary>
    /// <returns>
    ///     <see langword="true" /> when an iteration is available (read it via <see cref="GetResult" />);
    ///     otherwise, <see langword="false" />.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    ///     Thrown when the job has not been assigned or is still running. A job fault, if any, is rethrown as
    ///     the original exception on the first call.
    /// </exception>
    /// <remarks>
    ///     The enumeration is resumable: <see cref="GetResult" /> reads the cached iteration, so a consumer that
    ///     is blocked on backpressure can park between iterations without losing position. A job fault is
    ///     surfaced once, on the first call — the faulted job is disposed before the exception is rethrown.
    /// </remarks>
    [PublicAPI]
    public bool NextResult()
    {
        ThrowIfJobRunningOrNotAssigned(_jobTask is null or { IsCompleted: false });

        // Surface a job fault once, on the first iteration: rethrow the original exception after disposing the
        // faulted job, so a faulty segment fails fast at head-of-line extraction.
        if (_cursor == -1)
        {
            try
            {
                _jobTask!.GetAwaiter().GetResult();
            }
            catch
            {
                Dispose();

                throw;
            }
        }

        // Fully exhausted.
        if (_cursor == _count)
            return false;

        // Edge case: an empty descriptor that still carries a covering watermark (folded via Append(Watermark)
        // before the job ran) yields exactly one watermark-only iteration.
        if (_count == 0 && !_watermark.IsNothing)
        {
            _current = (default!, default!, _watermark);
            _state = WarmResult.WatermarkOnly;
            _cursor += 1;

            return true;
        }

        // The iteration after the last key: reset the current result and report exhaustion.
        if (++_cursor == _count)
        {
            _current = default;
            _state = default;

            return false;
        }

        var key = _keys[_cursor];

        // The covering watermark is delivered with the last buffered key.
        var watermark = _cursor == _count - 1 ? _watermark : default;

        if (_results.TryGetValue(key, out var result))
        {
            _current = (key, result!, watermark);
            _state = WarmResult.KeyValuePair;
        }
        else
        {
            _current = (key, default!, watermark);
            _state = WarmResult.KeyOnly;
        }

        return true;
    }

    /// <summary>
    ///     Resets the descriptor for reuse in the pool: disposes the completed job, clears the key and result
    ///     buffers and rewinds the enumerator.
    /// </summary>
    /// <exception cref="InvalidOperationException">Thrown when the assigned job is still running.</exception>
    /// <remarks>
    ///     Intended for the normal completion path: the warmer recycles a completed descriptor after its results
    ///     have been drained. Shutdown uses <see cref="DisposeAsync" /> instead, which awaits a still-running job.
    /// </remarks>
    [PublicAPI]
    public void Recycle()
    {
        ThrowIfJobRunning(_jobTask is { IsCompleted: false });

        _job?.Dispose();

        if (RuntimeHelpers.IsReferenceOrContainsReferences<TKey>())
            Array.Clear(_keys);

        _watermark = default;
        _results.Clear();

        _count = 0;
        _sealed = false;

        _cursor = -1;
        _current = default;
        _state = default;

        _jobTask = null;
        _job = null;
    }

    /// <summary>
    ///     Disposes the descriptor for shutdown paths: awaits the job (which may still be running) and disposes
    ///     it, suppressing the task's exception.
    /// </summary>
    /// <remarks>
    ///     The normal success path recycles descriptors through <see cref="Recycle" /> instead; this path is used
    ///     when the pool is torn down while a job is in flight. A fault or cancellation surfacing during shutdown
    ///     is expected and suppressed.
    /// </remarks>
    public async ValueTask DisposeAsync()
    {
        if (_job is null)
            return;

        using (_job)
        {
            await _jobTask!.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        _job = null;
    }

    /// <summary>
    ///     Disposes the job of a completed descriptor without resetting it for reuse.
    /// </summary>
    /// <exception cref="InvalidOperationException">Thrown when the assigned job is still running.</exception>
    /// <remarks>
    ///     Used to release a faulted job when its fault surfaces in <see cref="NextResult" />, and during teardown
    ///     for already-completed descriptors. Never awaits a running task — use <see cref="DisposeAsync" />.
    /// </remarks>
    public void Dispose()
    {
        if (_job is null)
            return;

        ThrowIfJobRunning(_jobTask is { IsCompleted: false });

        _job?.Dispose();

        _job = null;
    }

    #region guards

    private const string SealedMessage = "The descriptor is sealed and cannot accept more keys.";
    private const string JobAssignedMessage = "A job has already been assigned to this descriptor.";
    private const string JobNotReadyMessage = "The job is not assigned or is still running.";
    private const string JobRunningMessage = "The job is still running.";

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void ThrowIfSealed([DoesNotReturnIf(true)] bool isSealed)
    {
        if (isSealed)
            throw new InvalidOperationException(SealedMessage);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void ThrowIfJobAssigned([DoesNotReturnIf(true)] bool isJobAssigned)
    {
        if (isJobAssigned)
            throw new InvalidOperationException(JobAssignedMessage);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void ThrowIfJobRunningOrNotAssigned([DoesNotReturnIf(true)] bool isJobRunningOrNotAssigned)
    {
        if (isJobRunningOrNotAssigned)
            throw new InvalidOperationException(JobNotReadyMessage);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void ThrowIfJobRunning([DoesNotReturnIf(true)] bool isJobRunning)
    {
        if (isJobRunning)
            throw new InvalidOperationException(JobRunningMessage);
    }

    #endregion
}

/// <summary>Describes the kind of the current result iteration of a <see cref="JobDescriptor{TKey,TWarm,THasher}" />.</summary>
internal enum WarmResult
{
    /// <summary>No iteration has been produced yet, or the results are exhausted.</summary>
    Undefined = 0,

    /// <summary>The iteration carries only a key: the job recorded no warm data for it.</summary>
    KeyOnly = 1,

    /// <summary>The iteration carries only the covering watermark (an empty descriptor with a folded watermark).</summary>
    WatermarkOnly = 2,

    /// <summary>The iteration carries a key with its warm data; the final iteration also carries the covering watermark.</summary>
    KeyValuePair = 3
}
