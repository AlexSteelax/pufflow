using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Tests.Transforms;

/// <summary>
///     Black-box tests for <c>FilterBy</c> over <see cref="Carrier{T}"/> streams under watermark coalescing
///     (backed by the <c>BypassFilter</c> carrier variants): values failing the predicate are dropped, progress
///     never regresses or leads the input, and the stream closes on the input maximum. The envelope shape
///     (coalescing) is internal — <see cref="Assert.CarrierEqual"/> checks the progress invariants.
///     One partial file per surface.
/// </summary>
public static partial class CarrierBypassFilterTests
{
    private const int TimeoutMs = 2_000;
}
