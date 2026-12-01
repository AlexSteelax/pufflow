using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using JinShil.MixinSourceGenerator;
using Steelax.Pufflow.Abstractions;
using Steelax.Toolkit.HighPerformance.Primitives;

namespace Steelax.Pufflow.Adapters;

/// <summary>
///     A producator-shaped write-side spool: its surface matches <see cref="IProducator{T}"/> exactly
///     (<see cref="TryWrite"/> / <see cref="TryComplete"/>), with flushing folded into both operations.
///     Values rejected by the target are parked in the supplied <see cref="IRingBuffer{T}"/> (any implementation:
///     an array-backed <c>RingBuffer{T}</c> or an inline <c>SingleSlot{T}</c>). <see cref="TryWrite"/> delivers a
///     value directly or parks it, returning <see langword="false"/> only when neither the target nor the buffer
///     accepts it (backpressure — retry). <see cref="TryComplete"/> flushes every parked value into the target and
///     completes it, returning <see langword="false"/> while the target is still full (retry on the readiness
///     signal) and <see langword="true"/> once the sequence is done. <see cref="Flush"/> pushes the parked values
///     alone (query <see cref="HasCapacity"/> afterwards); <see cref="HasCapacity"/> reports whether a value can be
///     parked right now.
/// </summary>
/// <typeparam name="T">The value type flowing through the producator.</typeparam>
/// <typeparam name="TProducator">The concrete push producator type.</typeparam>
/// <typeparam name="TBuffer">The parking ring buffer (an <see cref="IRingBuffer{T}"/> implementation).</typeparam>
[PublicAPI]
public struct Spooler<T, TProducator, TBuffer> : IProducator<T>
    where TProducator : IProducator<T>
    where TBuffer : IRingBuffer<T>
{
    [MixinIgnore] private TProducator _instance;
    private TBuffer _buffer;
    
    private CompletedState _completed = CompletedState.None;

    /// <summary>The underlying producator; exposed by reference so composed wrappers can reach it.</summary>
    [MixinIgnore, UnscopedRef] public ref TProducator GetPinnableReference() => ref _instance;

    /// <summary>
    /// 
    /// </summary>
    /// <returns></returns>
    [UnscopedRef] public ref TBuffer GetPinnableBufferReference() => ref _buffer;

    /// <summary>Binds the spool to the producator and the parking ring buffer.</summary>
    /// <param name="producator">The push target written through the spool.</param>
    /// <param name="buffer">The parking ring buffer that holds values rejected by the target.</param>
    internal Spooler(TProducator producator, TBuffer buffer)
    {
        _instance = producator;
        _buffer = buffer;
        _completed = CompletedState.None;
    }

    /// <summary>
    /// 
    /// </summary>
    [PublicAPI]
    public int Count
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _buffer.Count;
    }

    /// <summary>
    ///     Delivers a value into the target directly, or parks it in the ring buffer when the target is full.
    ///     Previously parked values are flushed first so delivery order is preserved.
    /// </summary>
    /// <param name="value">The value to write.</param>
    /// <returns>
    ///     <see langword="true"/> when the value was delivered or parked; <see langword="false"/> when the target
    ///     is full and the parking ring holds values (backpressure — retry on the readiness signal).
    /// </returns>
    /// <exception cref="InvalidOperationException">
    ///     Thrown when the write sequence is flushing or already completed.
    /// </exception>
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryWrite(T value)
    {
        if (_completed is CompletedState.Flushing or CompletedState.Completed)
            throw new InvalidOperationException("The write sequence is flushing or already completed.");
        
        // Flush parked values into the target as capacity allows, so order is preserved.
        while (!_buffer.IsEmpty)
        {
            ref var parked = ref _buffer.Peek();

            if (!_instance.TryWrite(parked))
                return _buffer.TryEnqueue(value);
            
            _buffer.TryDequeue(out _);
        }
        
        if (_instance.TryWrite(value))
            return true;
        
        if (_buffer.TryEnqueue(value))
            return true;
        
        return false;
    }

    /// <summary>
    ///     Pushes the parked values into the target as capacity allows, so delivery order is preserved. A no-op when
    ///     the buffer is empty (including after completion). Inspect <see cref="HasCapacity"/> afterwards to learn
    ///     whether a new value can be accepted.
    /// </summary>
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Flush()
    {
        while (!_buffer.IsEmpty)
        {
            ref var parked = ref _buffer.Peek();

            if (!_instance.TryWrite(parked))
                return;
            
            _buffer.TryDequeue(out _);
        }
    }

    /// <summary>
    ///     Whether a value can be parked right now: the parking buffer has a free slot and the sequence is not
    ///     completing. Advisory — the authoritative acceptance is decided by <see cref="TryWrite"/>.
    /// </summary>
    [PublicAPI]
    public bool HasCapacity
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _buffer.Count < _buffer.Capacity;
    }

    /// <summary>
    ///     Completes the write sequence. On a normal completion (<paramref name="ex"/> is <see langword="null"/>)
    ///     every parked value is flushed into the target first. On a fault (<paramref name="ex"/> is not
    ///     <see langword="null"/>) the parked values are abandoned and the target is completed with the error
    ///     immediately — a faulting stream must not stall on backpressure from a reader that is already going down.
    ///     Returns <see langword="false"/> while the target rejects writes/completion (retry on the readiness
    ///     signal) and <see langword="true"/> once the sequence is done.
    /// </summary>
    /// <param name="ex">The completion exception, or <see langword="null"/> for a normal completion.</param>
    /// <returns>
    ///     <see langword="true"/> when the write sequence has completed; <see langword="false"/> when it must be
    ///     retried after capacity becomes available (graceful completion only — the fault path never retries).
    /// </returns>
    /// <exception cref="NotSupportedException">
    ///     Thrown when the target refuses to complete: on the fault path when it is already terminated, or when it
    ///     rejects completing with a flush error. Both indicate a terminal state the spool cannot recover from.
    /// </exception>
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryComplete(Exception? ex = null)
    {
        // Once completed, the sequence is terminal — repeated completion is a no-op.
        if (_completed == CompletedState.Completed)
            return true;
        
        // Enter the flushing state: further TryWrite calls are rejected until completion resolves.
        _completed = CompletedState.Flushing;
        
        if (ex is not null)
        {
            // Fault branch: the stream is aborting. Parked values are abandoned rather than flushed — the
            // target is completed with the error immediately, so completion cannot stall on backpressure
            // from a reader that is already going down. This branch never retries.
            if (!_instance.TryComplete(ex))
                throw new NotSupportedException(ExceptionMessages.CompleteNotSupportedFaultPath);
        }
        else
        {
            // Finalization branch: flush every parked value into the target in order. The flush is
            // iterative — TryComplete returns false while the target is full, letting the caller wait for
            // readiness and retry until the buffer drains.
            while (!_buffer.IsEmpty)
            {
                ref var value = ref _buffer.Peek();

                try
                {
                    if (!_instance.TryWrite(value))
                        return false; // target is full — retry after capacity becomes available
                }
                catch (Exception ex2)
                {
                    // A flush throw fails the stream: complete the target with the error and finish here.
                    if (!_instance.TryComplete(ex2))
                        throw new NotSupportedException(ExceptionMessages.CompleteNotSupportedFlushError);
                    
                    _completed = CompletedState.Completed;
                    return true;
                }

                _buffer.TryDequeue(out _);
            }

            // Buffer drained — finish the target. A refusal here is backpressure from the push chain (a
            // downstream spool flushing), not a terminal error: return false so the caller retries once the
            // downstream capacity frees. For Conduit-backed targets completion is idempotent, so this false
            // never recurses into an already-terminated target.
            if (!_instance.TryComplete())
                return false;
        }
        
        _completed = CompletedState.Completed;
        return true;
    }

    private enum CompletedState : byte
    {
        None,
        Flushing,
        Completed
    }
}

/// <inheritdoc cref="Spooler{T, TProducator, TBuffer}"/>
[PublicAPI]
[Mixin(typeof(Spooler<,,>))]
[StructLayout(LayoutKind.Auto)]
public partial struct Spooler<T, TBuffer>
    where TBuffer : IRingBuffer<T>
{
    [MixinIgnore] private readonly IProducator<T> _instance;
    
    /// <inheritdoc cref="Spooler{T, TProducator, TBuffer}.GetPinnableReference()"/>
    [MixinIgnore, UnscopedRef] public readonly ref readonly IProducator<T> GetPinnableReference() => ref _instance;
    
    /// <inheritdoc cref="Spooler{T, TProducator, TBuffer}(TProducator, TBuffer)"/>
    internal Spooler(IProducator<T> producator, TBuffer buffer)
    {
        _instance = producator;
        _buffer = buffer;
    }
}

/// <summary>
///     An asynchronous write-side spool: the <see cref="Spooler{T, TProducator, TBuffer}"/> members are mixed in,
///     and the asynchronous wait is added so a producer can await write capacity without spinning.
/// </summary>
/// <typeparam name="T">The value type flowing through the producator.</typeparam>
/// <typeparam name="TProducator">The concrete asynchronous push producator type.</typeparam>
/// <typeparam name="TBuffer">The parking ring buffer (an <see cref="IRingBuffer{T}"/> implementation).</typeparam>
[PublicAPI]
[Mixin(typeof(Spooler<,,>))]
[StructLayout(LayoutKind.Auto)]
internal partial struct AsyncSpooler<T, TProducator, TBuffer>
    where TProducator : IAsyncProducator<T>
    where TBuffer : IRingBuffer<T>
{
    [MixinIgnore] private TProducator _instance;
    
    /// <inheritdoc cref="Spooler{T, TProducator, TBuffer}.GetPinnableReference()"/>
    [MixinIgnore, UnscopedRef] public ref TProducator GetPinnableReference() => ref _instance;

    /// <inheritdoc cref="Spooler{T, TProducator, TBuffer}(TProducator, TBuffer)"/>
    internal AsyncSpooler(TProducator producator, TBuffer buffer)
    {
        _instance = producator;
        _buffer = buffer;
    }

    /// <inheritdoc cref="IAsyncProducator{T}.WaitToWriteAsync"/>
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public readonly ValueTask<bool> WaitToWriteAsync() => _instance.WaitToWriteAsync();
}

/// <inheritdoc cref="AsyncSpooler{T, TProducator, TBuffer}"/>
[PublicAPI]
[Mixin(typeof(Spooler<,,>))]
[Mixin(typeof(AsyncSpooler<,,>))]
[StructLayout(LayoutKind.Auto)]
public partial struct AsyncSpooler<T, TBuffer>
    where TBuffer : IRingBuffer<T>
{
    [MixinIgnore] private readonly IAsyncProducator<T> _instance;
    
    /// <inheritdoc cref="Spooler{T, TProducator, TBuffer}.GetPinnableReference()"/>
    [MixinIgnore, UnscopedRef] public readonly ref readonly IAsyncProducator<T> GetPinnableReference() => ref _instance;
    
    /// <inheritdoc cref="Spooler{T, TProducator, TBuffer}(TProducator, TBuffer)"/>
    internal AsyncSpooler(IAsyncProducator<T> instance, TBuffer buffer)
    {
        _instance = instance;
        _buffer = buffer;
    }
}