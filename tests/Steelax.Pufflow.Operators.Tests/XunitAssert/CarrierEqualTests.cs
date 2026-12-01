using Steelax.Pufflow.Sdk.Test.Common;
using Xunit.Sdk;

namespace Steelax.Pufflow.Operators.Tests.XunitAssert;

/// <summary>
///     Tests for <see cref="Assert.CarrierEqual"/>: a progress-faithful comparison of carrier streams — values
///     must appear in order, watermark progress must not regress or lead the input, and the final progress must
///     close on the expected maximum (intermediate bare coalescing is internal and ignored).
/// </summary>
public class CarrierEqualTests
{
    [Fact]
    public void ExactMatch_Passes() =>
        Assert.CarrierEqual(
            CarrierSeq<int>.Create().Item(1, 10).Item(2, 20).Item(3, 30),
            CarrierSeq<int>.Create().Item(1, 10).Item(2, 20).Item(3, 30));

    [Fact]
    public void ExtraIntermediateBares_AreAllowed() =>
        Assert.CarrierEqual(
            CarrierSeq<int>.Create().Item(1, 10).Item(2, 20).Item(3, 40),
            CarrierSeq<int>.Create().Item(1, 10).Item(2, 20).Bare(30).Item(3, 40));

    [Fact]
    public void CoalescedActual_MatchesBareBoundaries() =>
        Assert.CarrierEqual(
            CarrierSeq<int>.Create().Item(1, 10).Bare(30).Item(2, 40),
            CarrierSeq<int>.Create().Item(1, 10).Item(2, 40));

    [Fact]
    public void AllBare_WithMatchingFinalProgress_Passes() =>
        Assert.CarrierEqual(
            CarrierSeq<int>.Create().Bare(50).Bare(60),
            CarrierSeq<int>.Create().Bare(60));

    [Fact]
    public void EmptyVsEmpty_Passes() =>
        Assert.CarrierEqual(
            CarrierSeq<int>.Create(),
            CarrierSeq<int>.Create());

    [Fact]
    public void ValueMismatch_Throws() =>
        Assert.Throws<XunitException>(() => Assert.CarrierEqual(
            CarrierSeq<int>.Create().Item(1, 10).Item(2, 20),
            CarrierSeq<int>.Create().Item(1, 10).Item(3, 20)));

    [Fact]
    public void MissingValue_Throws() =>
        Assert.Throws<XunitException>(() => Assert.CarrierEqual(
            CarrierSeq<int>.Create().Item(1, 10).Item(2, 20),
            CarrierSeq<int>.Create().Item(1, 10)));

    [Fact]
    public void ExtraValue_Throws() =>
        Assert.Throws<XunitException>(() => Assert.CarrierEqual(
            CarrierSeq<int>.Create().Item(1, 10),
            CarrierSeq<int>.Create().Item(1, 10).Item(2, 20)));

    [Fact]
    public void WatermarkRegression_Throws() =>
        Assert.Throws<XunitException>(() => Assert.CarrierEqual(
            CarrierSeq<int>.Create().Item(1, 20).Item(2, 20),
            CarrierSeq<int>.Create().Item(1, 20).Item(2, 10)));

    [Fact]
    public void WatermarkLead_Throws() =>
        Assert.Throws<XunitException>(() => Assert.CarrierEqual(
            CarrierSeq<int>.Create().Item(1, 10).Item(2, 20),
            CarrierSeq<int>.Create().Item(1, 30).Item(2, 40)));

    [Fact]
    public void FinalProgressNotReached_Throws() =>
        Assert.Throws<XunitException>(() => Assert.CarrierEqual(
            CarrierSeq<int>.Create().Item(1, 10).Item(2, 20),
            CarrierSeq<int>.Create().Item(1, 10).Item(2, 15)));

    [Fact]
    public void AllBare_FinalProgressMismatch_Throws() =>
        Assert.Throws<XunitException>(() => Assert.CarrierEqual(
            CarrierSeq<int>.Create().Bare(50).Bare(60),
            CarrierSeq<int>.Create().Bare(50)));

    [Fact]
    public void EmptyExpected_NonEmptyActual_Throws() =>
        Assert.Throws<XunitException>(() => Assert.CarrierEqual(
            CarrierSeq<int>.Create(),
            CarrierSeq<int>.Create().Item(1, 10)));
}
