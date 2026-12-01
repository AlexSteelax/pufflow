using Steelax.Pufflow.Operators.Transforms;

namespace Steelax.Pufflow.Operators.Tests.Internal;

internal readonly struct TrueFilter : IFilter<int>
{
    public bool Match(scoped in int item) => true;
}

internal readonly struct EvenFilter : IFilter<int>
{
    public bool Match(scoped in int item) => item % 2 == 0;
}

internal readonly struct FalseFilter : IFilter<int>
{
    public bool Match(scoped in int item) => false;
}

internal readonly struct NotEqualsFilter(int excluded) : IFilter<int>
{
    public bool Match(scoped in int item) => item != excluded;
}

internal readonly struct EqualsFilter(int expected) : IFilter<int>
{
    public bool Match(scoped in int item) => item == expected;
}

internal readonly struct ModuloNotEqualFilter(int mod, int excluded) : IFilter<int>
{
    public bool Match(scoped in int item) => item % mod != excluded;
}

internal readonly struct GreaterThanOrEqualFilter(int min) : IFilter<int>
{
    public bool Match(scoped in int item) => item >= min;
}
