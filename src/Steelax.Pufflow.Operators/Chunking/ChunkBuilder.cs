using System.Buffers;
using System.Runtime.CompilerServices;
using Steelax.Toolkit.HighPerformance.Buffers;

namespace Steelax.Pufflow.Operators.Chunking;

/// <summary>
///     A pool-backed <see cref="IChunkBuilder{T,TChunk}"/> that produces <see cref="Chunk{T}"/> instances.
///     <see cref="TryTakeOrAppend"/> hands off a full chunk and starts the next one with the incoming item
///     parked (so <see cref="Count"/> is 1 after a release), and <see cref="TryTake"/> flushes the partial chunk.
///     Also serves as the value accumulator for <see cref="CarrierChunkBuilder{T}"/> (see the internal append/take).
/// </summary>
/// <typeparam name="T">The type of the accumulated elements.</typeparam>
/// <remarks>Rents buffers from <see cref="ArrayPool{T}.Shared"/> and returns them on completion or disposal. Not thread-safe.</remarks>
[PublicAPI]
public struct ChunkBuilder<T> : IChunkBuilder<T, Chunk<T>>
{
    private readonly MemoryOwnerPool<T> _pool;
    private readonly int _minimumSize;
    
    private MemoryOwnerPool<T>.MemoryOwner? _buffer;

    private ArraySegment<T> _segment;
    private int _count;

    /// <summary>Initializes the builder with the chunk size and buffer-pool settings.</summary>
    /// <param name="minimumSize">The minimum number of elements per chunk.</param>
    /// <param name="capacityBudget">The maximum buffer capacity the pool may rent.</param>
    /// <param name="capacityStrategy">The buffer sizing strategy of the pool.</param>
    public ChunkBuilder(int minimumSize, int capacityBudget = MemoryOwnerPool<T>.DefaultCapacity, CapacityStrategy capacityStrategy = CapacityStrategy.Exact)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(minimumSize, 1);
        
        _minimumSize = minimumSize;
        _pool = new MemoryOwnerPool<T>(capacityBudget, capacityStrategy);
        _buffer = null;
        _count = 0;
    }

    /// <inheritdoc/>
    public int Count => _count;
    
    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryTakeOrAppend(T item, out Chunk<T> chunk)
    {
        if (_buffer is null)
        {
            _buffer = _pool.Allocate(_minimumSize);
            _segment = _buffer.DangerousGetArray();
        }
        
        // The minimum size is 1, otherwise a single element could never be returned in a chunk.
        // Append first,
        _segment[_count++] = item;
        
        // then check whether the chunk must be handed off. Checking after appending prevents a
        // ready chunk from being left parked.
        if (_segment.Count == _count)
        {
            _buffer.DangerousSlice(0, _count);
            chunk = new Chunk<T>(_buffer);
            _buffer = null;
            _segment = default;
            _count = 0;

            return true;
        }
        
        chunk = default;
        return false;
    }

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryTake(out Chunk<T> chunk)
    {
        if (_buffer is null)
        {
            chunk = default;
            return false;
        }
        
        _buffer.DangerousSlice(0, _count);
        chunk = new Chunk<T>(_buffer);
        _buffer = null;
        _segment = default;
        _count = 0;

        return true;
    }

    /// <summary>Returns the current buffer to the pool, if it has not been completed.</summary>
    public void Dispose()
    {
        if (_buffer is null)
            return;
        
        _buffer.Dispose();

        _segment = default;
        _buffer = null;
        _count = 0;
    }
}


