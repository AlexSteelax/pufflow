using Steelax.Pufflow.Operators.Chunking;
using Steelax.Pufflow.Operators.Warming;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Tests;

/// <summary>
///     Shared helpers for operator tests: common pipeline runners, channel filling, and carrier/union
///     extraction utilities.
/// </summary>
public static class TestHelper
{
    public static IEnumerable<Carrier<T>> ToFlat<T>(this IEnumerable<Carrier<Chunk<T>>> items)
    {
        foreach (var item in items)
        {
            var watermark = item.Watermark;

            if (item.HasValue)
            {
                var chunk = item.Value;

                using (chunk)
                {
                    foreach (var value in chunk)
                        yield return new Carrier<T>(value, watermark);
                }
            }
            else if (!watermark.IsNothing)
            {
                yield return new Carrier<T>(watermark);
            }
        }
    }

    public static IEnumerable<Carrier<TValue>> OnlyPassthrough<TKey, TValue, TGroup, TWarm>(this IEnumerable<Carrier<WarmOutput<TKey, TValue, TGroup, TWarm>>> items)
    {
        foreach (var item in items)
        {
            if (item.HasValue)
            {
                if (item.Value.State == WarmOutputState.Passthrough)
                    yield return new Carrier<TValue>(item.Value.Passthrough, item.Watermark);
            }
            else if (item.HasWatermark)
            {
                yield return new Carrier<TValue>(item.Watermark);
            }
        }
    }
    
    public static IEnumerable<Carrier<TValue>> OnlyPassthroughAndAccumulated<TKey, TValue, TWarm>(this IEnumerable<Carrier<WarmOutput<TKey, TValue, TValue, TWarm>>> items)
    {
        foreach (var item in items)
        {
            if (item.HasValue)
            {
                switch (item.Value.State)
                {
                    case WarmOutputState.Passthrough:
                        yield return new Carrier<TValue>(item.Value.Passthrough, item.Watermark);
                        break;
                    case WarmOutputState.Accumulated:
                        yield return new Carrier<TValue>(item.Value.Accumulated, item.Watermark);
                        break;
                }
            }
            else if (item.HasWatermark)
            {
                yield return new Carrier<TValue>(item.Watermark);
            }
        }
    }
}