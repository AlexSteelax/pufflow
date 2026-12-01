namespace Steelax.Pufflow.Operators.Transforms;

internal static partial class BypassManyMapper<TIn, TOut, TMapper>
    where TMapper : struct, IManyMapper<TIn, TOut>;