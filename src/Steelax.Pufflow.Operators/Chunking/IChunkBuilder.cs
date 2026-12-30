using System.Diagnostics.CodeAnalysis;

namespace Steelax.Pufflow.Operators.Chunking;

/// <summary>
///     Accumulates a stream of items into pooled <typeparamref name="TChunk"/> instances, released either
///     when a chunk fills or when explicitly flushed.
/// </summary>
/// <typeparam name="T">The type of the accumulated items.</typeparam>
/// <typeparam name="TChunk">The chunk type produced by this builder.</typeparam>
public interface IChunkBuilder<in T, TChunk> : IDisposable
{
    /// <summary>
    ///     Appends <paramref name="item"/> to the current chunk and, when the chunk fills, hands it off.
    /// </summary>
    /// <param name="item">The item to append.</param>
    /// <param name="chunk">The completed chunk, when <see langword="true"/>.</param>
    /// <returns>
    ///     <see langword="true"/> when a chunk was released; the triggering item stays inside the released
    ///     chunk and a fresh chunk is started.
    /// </returns>
    bool TryTakeOrAppend(T item, [MaybeNullWhen(false)] out TChunk chunk);

    /// <summary>
    ///     Flushes the buffered items as a partial chunk.
    /// </summary>
    /// <param name="chunk">The flushed chunk, when <see langword="true"/>.</param>
    /// <returns><see langword="true"/> when buffered items were flushed.</returns>
    bool TryTake([MaybeNullWhen(false)] out TChunk chunk);
    
    /// <summary>The number of buffered items not yet released in a chunk.</summary>
    int Count { get; }
}