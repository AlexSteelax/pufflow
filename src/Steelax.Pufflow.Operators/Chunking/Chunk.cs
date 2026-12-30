using System.Runtime.CompilerServices;
using Steelax.Toolkit.HighPerformance.Buffers;

namespace Steelax.Pufflow.Operators.Chunking;

/// <summary>
///     A pool-backed chunk that exposes the accumulated elements as a span or via enumeration.
/// </summary>
/// <typeparam name="T">The type of the accumulated elements.</typeparam>
/// <remarks>
///     <para>
///         The chunk must be disposed exactly once to return the underlying buffer to the pool. After
///         disposal the chunk (and any enumerator obtained from it) no longer references the buffer.
///     </para>
/// </remarks>
[PublicAPI]
public readonly struct Chunk<T> : IDisposable
{
    private readonly MemoryOwnerPool<T>.MemoryOwner _buffer;

    /// <summary>Gets the accumulated elements of the chunk as a read-only span.</summary>
    public ReadOnlySpan<T> Span
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _buffer.Span;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal Chunk(MemoryOwnerPool<T>.MemoryOwner buffer) => _buffer = buffer;

    /// <summary>
    ///     Returns the underlying buffer to the pool and releases the thread-local enumerator (if one was
    ///     obtained from this chunk). Safe to call once; the chunk becomes empty afterwards.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Dispose() => _buffer.Dispose();

    /// <summary>Returns an enumerator over the accumulated elements of the chunk.</summary>
    /// <returns>An enumerator over the chunk's elements.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public MemoryOwnerPool<T>.MemoryOwner.Enumerator GetEnumerator() => _buffer.GetEnumerator();
    
    /// <summary>Exposes the accumulated elements as a read-only list.</summary>
    /// <returns>The chunk's elements as a read-only list.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public IReadOnlyList<T> AsReadOnlyList() => _buffer;
}