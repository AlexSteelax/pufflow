using Steelax.Pufflow.Sdk.Test.Common;
using Steelax.Pufflow.Tests.Internal;
using Steelax.Toolkit.HighPerformance.Primitives;

namespace Steelax.Pufflow.Tests.Adapters;

/// <summary>
///     Tests for the <see cref="Spooler{T, TProducator, TBuffer}"/> producator-shaped spool: <see cref="Spooler{T, TProducator, TBuffer}.TryWrite"/>
///     delivers a value or parks it in the supplied ring buffer (returning <see langword="false"/> only on
///     backpressure), and <see cref="Spooler{T, TProducator, TBuffer}.TryComplete"/> flushes every parked value
///     before completing the target on a normal completion (returning <see langword="false"/> while the target is
///     still full), or completes immediately with the error on a fault.
/// </summary>
public static partial class SpoolerTests
{
    private static (Spooler<int, IProducator<int>, TBuffer> Spool, ToggleProducator<int> Target) Create<TBuffer>(TBuffer buffer, bool accepting = true)
        where TBuffer : IRingBuffer<int>
    {
        var target = new ToggleProducator<int> { Accepting = accepting };
        return (new Spooler<int, IProducator<int>, TBuffer>(target, buffer), target);
    }

    private static (Spooler<int, IProducator<int>, SingleSlot<int>> Spool, ToggleProducator<int> Target) Create(bool accepting = true)
    {
        return Create(new SingleSlot<int>(), accepting);
    }
    
    private static (AsyncSpooler<int, SingleSlot<int>> Spool, NotifiedChannel<int> Channel) CreateAwaitable(int capacity = 1)
    {
        var channel = new NotifiedChannel<int>(capacity);
        var spool = new AsyncSpooler<int, SingleSlot<int>>(channel.GetWriter(), new SingleSlot<int>());
        return (spool, channel);
    }
}