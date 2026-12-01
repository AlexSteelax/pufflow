using Steelax.Pufflow.Operators.Transforms;

namespace Steelax.Pufflow.Operators.Tests.Transforms;

/// <summary>
///     Black-box tests for the <c>Map()</c> operator: each element is projected 1:1 through the mapper. The
///     operator routes through the single 1:N machinery of <c>BypassManyMapper</c> by adapting the 1:1
///     <see cref="IMapper{TIn, TOut}"/> into an <see cref="IManyMapper{TIn, TOut}"/> via
///     <see cref="MapAsManyMapper{TIn, TOut, TMapper}"/>. One partial file per surface; the async variants are
///     mixins and carry only smoke coverage.
/// </summary>
public static partial class BypassMapperTests
{
    private const int TimeoutMs = 1_000;

    internal readonly struct TimesTenMapper : IMapper<int, int>
    {
        public int Map(scoped in int item) => item * 10;
    }

    internal readonly struct IncrementMapper : IMapper<int, int>
    {
        public int Map(scoped in int item) => item + 1;
    }

    internal readonly struct IdentityMapper : IMapper<int, int>
    {
        public int Map(scoped in int item) => item;
    }
}
