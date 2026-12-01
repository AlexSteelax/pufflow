namespace Steelax.Pufflow.Operators.Tests.Transforms;

/// <summary>
///     Black-box tests for the <c>Filter()</c> operator (backed by the <c>BypassFilter</c> family): the
///     non-carrier variants drop values that fail the <see cref="IFilter{T}"/> predicate and forward the rest.
///     One partial file per push/pull surface (sync/async).
/// </summary>
public static partial class BypassFilterTests
{
    private const int TimeoutMs = 1_000;
}
