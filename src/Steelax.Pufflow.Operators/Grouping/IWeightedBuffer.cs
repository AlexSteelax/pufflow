using System.Diagnostics.CodeAnalysis;

namespace Steelax.Pufflow.Operators.Grouping;

/// <summary>
/// 
/// </summary>
public interface IWeightedBuffer<in TIn, TOut>
{
    /// <summary>
    /// 
    /// </summary>
    /// <param name="item"></param>
    /// <returns></returns>
    int Append(TIn item);
    
    /// <summary>
    /// 
    /// </summary>
    /// <param name="item"></param>
    /// <param name="weight"></param>
    /// <returns></returns>
    bool TryTake([MaybeNullWhen(false)] out TOut item, out int weight);
}