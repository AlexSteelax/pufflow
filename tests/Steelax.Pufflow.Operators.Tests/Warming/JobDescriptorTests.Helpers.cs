using Steelax.Pufflow.Operators.Warming;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Tests.Warming;

public static partial class JobDescriptorTests
{
    /// <summary>Drains the resumable enumerator into a list of named iterations.</summary>
    internal static List<(WarmResult State, int Key, string? Value, Watermark Watermark)> Collect(
        JobDescriptor<int, string, DefaultHasher<int>> descriptor)
    {
        var results = new List<(WarmResult State, int Key, string? Value, Watermark Watermark)>();

        while (descriptor.NextResult())
        {
            var state = descriptor.GetResult(out var key, out var value, out var watermark);
            results.Add((state, key, value, watermark));
        }

        return results;
    }
}
