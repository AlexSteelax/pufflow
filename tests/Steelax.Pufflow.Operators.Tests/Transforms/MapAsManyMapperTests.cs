using Steelax.Pufflow.Operators.Transforms;

namespace Steelax.Pufflow.Operators.Tests.Transforms;

/// <summary>
///     Unit tests for the <see cref="MapAsManyMapper{TIn, TOut, TMapper}"/> adapter that lets the 1:1
///     <c>Map</c> operator route through the 1:N machinery: it yields exactly one mapped value per
///     <c>Reset</c>, and the projection stays lazy (invoked at <c>TryRead</c>, never at <c>Reset</c>).
/// </summary>
public class MapAsManyMapperTests
{
    /// <summary>Counts <see cref="IMapper{TIn, TOut}.Map"/> invocations to pin the laziness contract.</summary>
    private readonly struct CountingMapper : IMapper<int, int>
    {
        public static int Calls;

        public int Map(scoped in int item)
        {
            Calls++;
            return item * 10;
        }
    }

    [Fact]
    public void EmitsSingleValuePerReset_ThenExhausted()
    {
        var adapter = new MapAsManyMapper<int, int, BypassMapperTests.TimesTenMapper>(new BypassMapperTests.TimesTenMapper());

        adapter.Reset(5);
        Assert.False(adapter.IsCompleted);

        Assert.True(adapter.TryRead(out var value));
        Assert.Equal(50, value);

        Assert.False(adapter.TryRead(out _));
        Assert.True(adapter.IsCompleted);
    }

    [Fact]
    public void TryRead_BeforeReset_ReturnsFalse()
    {
        var adapter = new MapAsManyMapper<int, int, BypassMapperTests.TimesTenMapper>(new BypassMapperTests.TimesTenMapper());

        Assert.False(adapter.TryRead(out _));
        Assert.True(adapter.IsCompleted);
    }

    [Fact]
    public void Mapping_IsLazy_NotInvokedInReset()
    {
        CountingMapper.Calls = 0;
        var adapter = new MapAsManyMapper<int, int, CountingMapper>(new CountingMapper());

        adapter.Reset(7);
        Assert.Equal(0, CountingMapper.Calls);

        Assert.True(adapter.TryRead(out var value));
        Assert.Equal(70, value);
        Assert.Equal(1, CountingMapper.Calls);
    }

    [Fact]
    public void Reset_WithoutTryRead_OverwritesInput()
    {
        var adapter = new MapAsManyMapper<int, int, BypassMapperTests.TimesTenMapper>(new BypassMapperTests.TimesTenMapper());

        adapter.Reset(1);
        adapter.Reset(2);

        // Only the latest input is projected — a skipped value leaves no stale output behind.
        Assert.True(adapter.TryRead(out var value));
        Assert.Equal(20, value);
        Assert.True(adapter.IsCompleted);
    }
}
