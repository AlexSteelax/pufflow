using System.Diagnostics.CodeAnalysis;

namespace Steelax.Pufflow.Operators.Grouping;

/// <summary>
///     Accumulates values and drains them as weighted group items, releasing the buffered weight against a
///     shared budget (used by the warming operator's per-key delayed buffers).
/// </summary>
/// <typeparam name="TIn">The type of the accumulated values.</typeparam>
/// <typeparam name="TOut">The type of the drained group items.</typeparam>
public interface IWeightedBuffer<in TIn, TOut>
{
    /// <summary>
    ///     Buffers <paramref name="item"/> for later draining.
    /// </summary>
    /// <param name="item">The value to buffer.</param>
    /// <returns>The weight the item contributes to the buffer (charged against the shared weight budget).</returns>
    int Append(TIn item);
    
    /// <summary>
    ///     Drains the buffered values as a group item.
    /// </summary>
    /// <param name="item">The drained group item, when <see langword="true"/>.</param>
    /// <param name="weight">The released weight of the group (<c>0</c> when nothing was drained).</param>
    /// <returns><see langword="true"/> when buffered values were drained.</returns>
    bool TryTake([MaybeNullWhen(false)] out TOut item, out int weight);
}