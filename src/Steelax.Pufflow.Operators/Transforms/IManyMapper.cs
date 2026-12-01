namespace Steelax.Pufflow.Operators.Transforms;

/// <summary>
///     A 1:N mapping contract: loads a value of <typeparamref name="TIn"/> via <see cref="Reset"/> and yields
///     zero or more outputs of <typeparamref name="TOut"/> through the inherited pull surface
///     (<see cref="IConsumator{T}.TryRead"/> advances the iteration, <see cref="IConsumator{T}.IsCompleted"/>
///     reports exhaustion), so the mapper can be wrapped in a peek/ack <c>Cursor</c> for retry-safe draining.
/// </summary>
/// <typeparam name="TIn">The input element type loaded by <see cref="Reset"/>.</typeparam>
/// <typeparam name="TOut">The produced element type.</typeparam>
[PublicAPI]
public interface IManyMapper<in TIn, TOut> : IConsumator<TOut>
    where TIn : allows ref struct
    where TOut : allows ref struct
{
    /// <summary>Loads <paramref name="item"/> as the new expansion state.</summary>
    /// <param name="item">The input value to expand.</param>
    void Reset(TIn item);
}