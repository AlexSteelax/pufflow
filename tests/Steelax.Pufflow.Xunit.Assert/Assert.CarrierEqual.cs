// ReSharper disable CheckNamespace

using JetBrains.Annotations;
using Steelax.Pufflow.Progress;
using Xunit.Sdk;

namespace Xunit;

public partial class Assert
{
    /// <summary>
    ///     Asserts that <paramref name="actual"/> is progress-faithful to <paramref name="expected"/>: every
    ///     value-carrying carrier of <paramref name="expected"/> appears in <paramref name="actual"/> in order, the
    ///     watermark progress never regresses and never leads the progress the input has already delivered, and the
    ///     final watermark closes on the expected maximum. Extra bare-progress carriers in
    ///     <paramref name="actual"/> are allowed — the envelope shape (coalescing) is internal to the operator.
    /// </summary>
    /// <typeparam name="T">The carried value type.</typeparam>
    /// <param name="expected">The expected stream: values to appear and the progress boundaries.</param>
    /// <param name="actual">The stream to verify against those boundaries.</param>
    [PublicAPI]
    public static void CarrierEqual<T>(IEnumerable<Carrier<T>> expected, IEnumerable<Carrier<T>> actual)
    {
        var expectedValues = new List<Carrier<T>>();
        var expectedBoundaries = new List<Watermark>();
        var expectedMax = Watermark.Nothing;

        foreach (var item in expected)
        {
            var watermark = item.Watermark;

            if (watermark > expectedMax)
                expectedMax = watermark;

            if (item.HasValue)
            {
                expectedValues.Add(item);
                expectedBoundaries.Add(expectedMax);
            }
        }

        if (expectedValues.Count == 0 && expectedMax.IsNothing)
        {
            if (actual.Any())
                throw new XunitException("expected an empty carrier stream but actual is not empty");

            return;
        }

        var actualMax = Watermark.Nothing;
        var index = 0;

        foreach (var item in actual)
        {
            var watermark = item.Watermark;
            var boundary = index < expectedBoundaries.Count ? expectedBoundaries[index] : expectedMax;

            if (watermark > boundary)
                throw new XunitException($"watermark {watermark} leads the input progress boundary {boundary}");

            // A carrier without a watermark makes no progress claim: it cannot regress or advance the maximum,
            // but its value still participates in the value alignment below.
            if (!watermark.IsNothing)
            {
                if (watermark < actualMax)
                    throw new XunitException($"watermark regression {watermark} after {actualMax}");

                if (watermark > actualMax)
                    actualMax = watermark;
            }

            if (!item.HasValue)
                continue;

            if (index >= expectedValues.Count)
                throw new XunitException($"actual carries more values than expected (at index {index})");

            if (!EqualityComparer<T>.Default.Equals(item.Value, expectedValues[index].Value))
                throw new XunitException($"value mismatch at index {index}");

            index++;
        }

        if (index != expectedValues.Count)
            throw new XunitException($"expected {expectedValues.Count} values, actual had {index}");

        if (actualMax != expectedMax)
            throw new XunitException($"final progress {actualMax} does not close on the expected maximum {expectedMax}");
    }
}
