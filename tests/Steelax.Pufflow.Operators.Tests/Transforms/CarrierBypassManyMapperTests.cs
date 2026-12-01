using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Tests.Transforms;

/// <summary>
///     Black-box tests for <c>Expand</c> over <see cref="Carrier{T}"/> streams (backed by the
///     <c>BypassManyMapper</c> carrier variants): the input watermark attaches to the first output of each
///     expansion (the rest carry none), and bare-watermark heartbeats pass through as bare progress — progress
///     never regresses and closes on the input maximum. The envelope shape is internal
///     (<see cref="Assert.CarrierEqual"/>). One partial file per surface.
/// </summary>
public static partial class CarrierBypassManyMapperTests
{
    private const int TimeoutMs = 2_000;
}
