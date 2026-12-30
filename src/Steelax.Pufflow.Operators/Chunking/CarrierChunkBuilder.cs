using System.Buffers;
using System.Runtime.CompilerServices;
using Steelax.Pufflow.Progress;
using Steelax.Toolkit.HighPerformance.Buffers;

namespace Steelax.Pufflow.Operators.Chunking;

/// <summary>
///     A pool-backed <see cref="IChunkBuilder{T,TChunk}"/> that produces <see cref="Carrier{T}"/>-wrapped
///     <see cref="Chunk{T}"/> instances: values accumulate into the underlying <see cref="ChunkBuilder{T}"/> and the
///     maximum watermark of all appended carriers (including bare progress) is carried along.
/// </summary>
/// <typeparam name="T">The type of the accumulated elements.</typeparam>
/// <remarks>Rents buffers from <see cref="ArrayPool{T}.Shared"/> and returns them on completion or disposal. Not thread-safe.</remarks>
[PublicAPI]
public struct CarrierChunkBuilder<T> : IChunkBuilder<Carrier<T>, Carrier<Chunk<T>>>, IDisposable
{
    private ChunkBuilder<T> _chunker;
    private Watermark _watermark;

    /// <summary>Initializes the builder with the chunk size and buffer-pool settings.</summary>
    /// <param name="minimumSize">The minimum number of values per chunk.</param>
    /// <param name="capacityBudget">The maximum buffer capacity the pool may rent.</param>
    /// <param name="capacityStrategy">The buffer sizing strategy of the pool.</param>
    public CarrierChunkBuilder(int minimumSize, int capacityBudget = MemoryOwnerPool<T>.DefaultCapacity, CapacityStrategy capacityStrategy = CapacityStrategy.Exact)
    {
        _chunker = new ChunkBuilder<T>(minimumSize, capacityBudget, capacityStrategy);
        _watermark = Watermark.Nothing;
    }

    /// <inheritdoc/>
    /// <remarks>Counts values plus a single bare progress element (the accumulated watermark).</remarks>
    public int Count => _chunker.Count + Unsafe.BitCast<bool, byte>(!_watermark.IsNothing);
    
    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryTakeOrAppend(Carrier<T> item, out Carrier<Chunk<T>> chunk)
    {
        // Always fold the incoming watermark into the accumulated progress.
        if (item.Watermark > _watermark)
            _watermark = item.Watermark;
        
        if (item.HasValue)
        {
            if (_chunker.TryTakeOrAppend(item.Value, out var innerChunk))
            {
                chunk = new Carrier<Chunk<T>>(innerChunk, _watermark);
                _watermark = Watermark.Nothing;
                return true;
            }
        }
        
        chunk = default;
        return false;
    }

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryTake(out Carrier<Chunk<T>> chunk)
    {
        if (_chunker.TryTake(out var innerChunk))
        {
            chunk = new Carrier<Chunk<T>>(innerChunk, _watermark);
            _watermark = Watermark.Nothing;
            return true;
        }

        if (!_watermark.IsNothing)
        {
            chunk = new Carrier<Chunk<T>>(_watermark);
            _watermark = Watermark.Nothing;
            return true;
        }
        
        chunk = default;
        return false;
    }

    /// <summary>Returns the current buffer to the pool, if it has not been completed.</summary>
    public void Dispose()
    {
        _chunker.Dispose();
        _watermark = Watermark.Nothing;
    }
}