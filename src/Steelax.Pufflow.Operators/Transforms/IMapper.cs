namespace Steelax.Pufflow.Operators.Transforms;

/// <summary>
///     A pure 1:1 mapping contract: projects a value of <typeparamref name="TIn"/> into a value of
///     <typeparamref name="TOut"/> for the <c>Map</c> operator.
/// </summary>
/// <typeparam name="TIn">The input element type.</typeparam>
/// <typeparam name="TOut">The output element type.</typeparam>
[PublicAPI]
public interface IMapper<TIn, out TOut>
    where TIn : allows ref struct
    where TOut : allows ref struct
{
    /// <summary>Projects an input item into its output form.</summary>
    /// <param name="item">The item to project.</param>
    /// <returns>The projected item.</returns>
    TOut Map(scoped in TIn item);
}