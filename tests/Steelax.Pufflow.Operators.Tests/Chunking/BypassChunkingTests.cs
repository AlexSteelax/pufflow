using Steelax.Pufflow.Operators.Chunking;

namespace Steelax.Pufflow.Operators.Tests.Chunking;

/// <summary>
///     Black-box tests for the <c>Chunking().With(...).Use(...)</c> operator (backed by
///     <see cref="BypassChunking{T,TChunk,TBuilder}"/>): count-driven flush, linger-driven flush, EOF trailing
///     flush, fault propagation, and carrier watermark wrapping. One partial file per concern.
/// </summary>
public static partial class BypassChunkingTests
{
    private const int TimeoutMs = 2_000;
}
