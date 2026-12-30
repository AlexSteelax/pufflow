using Steelax.Pufflow.Operators.Chunking;
using Steelax.Pufflow.Progress;
using Steelax.Toolkit.HighPerformance.Buffers;
using Steelax.TypeForge;

namespace Steelax.Pufflow.Operators.Builders;

public static partial class ChunkBuilder
{
    /// <summary>
    ///     Fluent chain of the chunking operator started by <c>Chunking()</c> on a
    ///     <see cref="Fuse{T}"/> of <see cref="IAsyncConsumator{T}"/>: accumulates values into pool-backed
    ///     <see cref="Chunk{T}"/> instances, flushed by size or by the linger timer.
    /// </summary>
    /// <param name="left">The upstream consumator fuse to append the chunking stage to.</param>
    /// <typeparam name="T">The type of the input elements.</typeparam>
    [TypeForgeBuilder]
    public readonly ref partial struct AsyncConsumator<T>(Fuse<IAsyncConsumator<T>> left)
    {
        private const int DefaultCapacityBudget = MemoryOwnerPool<T>.DefaultCapacity;
        
        [ConstructFor]
        [StepWith(0, nameof(Steps.With))]
        private Fuse<IAsyncConsumator<Chunk<T>>> InternalUse(
            [StepFor(0)] TimeSpan linger,
            int minimumSize,
            int capacityBudget = DefaultCapacityBudget,
            CapacityStrategy strategy = CapacityStrategy.Exact,
            [StepFor(0)] TimeProvider? timeProvider = null)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(minimumSize);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(linger.Ticks);
            
            var chunker = new ChunkBuilder<T>(minimumSize, capacityBudget, strategy);
            
            return left.Next(BypassChunking<T, Chunk<T>, ChunkBuilder<T>>.AsyncConsumator.Configure(chunker, linger, timeProvider));
        }
        
        [ConstructFor]
        private Fuse<IAsyncConsumator<TChunk>> InternalUse<TChunk, TBuilder>(
            TBuilder chunker,
            TimeSpan linger,
            TimeProvider? timeProvider = null)
            where TBuilder : struct, IChunkBuilder<T, TChunk>
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(linger.Ticks);
            
            return left.Next(BypassChunking<T, TChunk, TBuilder>.AsyncConsumator.Configure(chunker, linger, timeProvider));
        }
    }
    
    /// <summary>
    ///     Fluent chain of the chunking operator started by <c>Chunking()</c> on a
    ///     <see cref="Fuse{T}"/> of <see cref="IAsyncConsumator{T}"/> carrying <see cref="Carrier{T}"/>
    ///     envelopes: accumulates values into pool-backed <see cref="Chunk{T}"/> instances, flushed by size
    ///     or by the linger timer and carrying the accumulated watermark.
    /// </summary>
    /// <param name="left">The upstream consumator fuse to append the chunking stage to.</param>
    /// <typeparam name="T">The type of the input elements.</typeparam>
    [TypeForgeBuilder]
    public readonly ref partial struct AsyncConsumatorCarrier<T>(Fuse<IAsyncConsumator<Carrier<T>>> left)
    {
        private const int DefaultCapacityBudget = MemoryOwnerPool<T>.DefaultCapacity;
        
        [ConstructFor]
        [StepWith(0, nameof(Steps.With))]
        private Fuse<IAsyncConsumator<Carrier<Chunk<T>>>> InternalUse(
            [StepFor(0)] TimeSpan linger,
            int minimumSize,
            int capacityBudget = DefaultCapacityBudget,
            CapacityStrategy strategy = CapacityStrategy.Exact,
            [StepFor(0)] TimeProvider? timeProvider = null)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(minimumSize);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(linger.Ticks);
            
            var chunker = new CarrierChunkBuilder<T>(minimumSize, capacityBudget, strategy);
            
            return left.Next(BypassChunking<Carrier<T>, Carrier<Chunk<T>>, CarrierChunkBuilder<T>>.AsyncConsumator.Configure(chunker, linger, timeProvider));
        }
        
        [ConstructFor]
        private Fuse<IAsyncConsumator<TChunk>> InternalUse<TChunk, TBuilder>(
            TBuilder chunker,
            TimeSpan linger,
            TimeProvider? timeProvider = null)
            where TBuilder : struct, IChunkBuilder<Carrier<T>, TChunk>
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(linger.Ticks);
            
            return left.Next(BypassChunking<Carrier<T>, TChunk, TBuilder>.AsyncConsumator.Configure(chunker, linger, timeProvider));
        }
    }
}