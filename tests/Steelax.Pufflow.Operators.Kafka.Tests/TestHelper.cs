using Confluent.Kafka;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators.Kafka.Tests;

public static class TestHelper
{
    extension<T>(IEnumerable<Carrier<T>> input)
    {
        public IEnumerable<T> ToValues()
            => input.Where(static s => s.HasValue).Select(static s => s.Value);

        public IEnumerable<long> ToWatermarks()
            => input.Where(static s => s.HasWatermark).Select(static s => (long)s.Watermark);
    }
    
    public static IEnumerable<TValue> ToResultValues<TKey, TValue>(IEnumerable<ConsumeResult<TKey, TValue>> input)
        => input.Select(static result => result.Message.Value);
}