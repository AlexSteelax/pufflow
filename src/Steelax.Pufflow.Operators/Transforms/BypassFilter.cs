namespace Steelax.Pufflow.Operators.Transforms;

/// <summary>
///     The <c>Filter</c> operator over <see cref="IFilter{T}"/> predicates: drops values that fail to match and
///     forwards the rest. The carrier variants coalesce watermark progress (see the nested pipes).
/// </summary>
/// <typeparam name="TValue">The carried value element type.</typeparam>
/// <typeparam name="TFilter">The filter predicate (a struct implementing <see cref="IFilter{TValue}"/>).</typeparam>
internal static partial class BypassFilter<TValue, TFilter>
    where TFilter : struct, IFilter<TValue>;