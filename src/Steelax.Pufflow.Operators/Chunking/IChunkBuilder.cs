using System.Diagnostics.CodeAnalysis;

namespace Steelax.Pufflow.Operators.Chunking;

/// <summary>
/// 
/// </summary>
/// <typeparam name="T"></typeparam>
/// <typeparam name="TChunk"></typeparam>
public interface IChunkBuilder<in T, TChunk> : IDisposable
{
    /// <summary>
    /// 
    /// </summary>
    /// <param name="item"></param>
    /// <param name="chunk"></param>
    /// <returns></returns>
    bool TryTakeOrAppend(T item, [MaybeNullWhen(false)] out TChunk chunk);

    /// <summary>
    /// 
    /// </summary>
    /// <param name="chunk"></param>
    /// <returns></returns>
    bool TryTake([MaybeNullWhen(false)] out TChunk chunk);
    
    /// <summary>
    /// 
    /// </summary>
    int Count { get; }
}