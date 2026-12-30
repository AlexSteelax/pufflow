using Steelax.Pufflow.Operators.Builders;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators;

public static partial class OperatorExtensions
{
    extension<T>(Fuse<IAsyncConsumator<T>> left)
    {
        /// <summary>
        ///     Starts the fluent chunking builder: values are accumulated into pool-backed chunks flushed by
        ///     size or by the linger timer.
        /// </summary>
        /// <returns>A chain entry point; finish with <c>With(linger).Use(...)</c>.</returns>
        public ChunkBuilder.AsyncConsumator<T> Chunking() => new(left);
    }
    
    extension<T>(Fuse<IAsyncConsumator<Carrier<T>>> left)
    {
        /// <summary>
        ///     Starts the fluent chunking builder over <see cref="Carrier{T}"/> envelopes: values are accumulated
        ///     into pool-backed chunks flushed by size or by the linger timer, preserving the envelope watermark.
        /// </summary>
        /// <returns>A chain entry point; finish with <c>With(linger).Use(...)</c>.</returns>
        public ChunkBuilder.AsyncConsumatorCarrier<T> Chunking() => new(left);
    }
}