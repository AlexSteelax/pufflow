using Steelax.Pufflow.Operators.Progress;

namespace Steelax.Pufflow.Operators.Tests.Progress;

/// <summary>
///     Tests for <see cref="WatermarkBarrier" /> round semantics: how the barrier gathers one watermark
///     contribution per source, computes their minimum, and releases it once a round is complete.
/// </summary>
public static partial class WatermarkBarrierTests;