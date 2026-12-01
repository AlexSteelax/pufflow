namespace Steelax.Pufflow.Operators.Transforms;

/// <summary>
///     A pure filter contract: decides whether a value passes through the <c>Filter</c> operator.
/// </summary>
/// <typeparam name="T">The value type being evaluated.</typeparam>
[PublicAPI]
public interface IFilter<T>
    where T: allows ref struct
{
    /// <summary>Indicates whether the item passes the filter.</summary>
    /// <param name="item">The item to evaluate.</param>
    /// <returns><see langword="true"/> to keep (forward) the item, <see langword="false"/> to drop it.</returns>
    bool Match(scoped in T item);
}