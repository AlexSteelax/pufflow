using System.Collections;
using JetBrains.Annotations;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Sdk.Test.Common;

/// <summary>
///     A fluent builder for <see cref="Carrier{T}"/> streams: mixes value-bearing, watermark-only and bare
///     progress items in one expression, and is itself an <see cref="IEnumerable{T}"/> so it can be passed
///     directly to the SDK source-emit overloads (<c>flow.On(...)</c>).
/// </summary>
/// <typeparam name="T">The carried value type.</typeparam>
[PublicAPI]
public sealed class CarrierSeq<T> : IEnumerable<Carrier<T>>
{
    private readonly List<Carrier<T>> _items = [];
    
    /// <summary>Adds a value-bearing carrier with an attached watermark.</summary>
    /// <param name="value">The carried value.</param>
    /// <param name="watermark">The raw watermark to attach.</param>
    public CarrierSeq<T> Item(T value, long watermark)
    {
        _items.Add(new Carrier<T>(value, Watermark.From(watermark)));
        return this;
    }

    /// <summary>Adds a value-bearing carrier without a watermark.</summary>
    /// <param name="value">The carried value.</param>
    public CarrierSeq<T> Item(T value)
    {
        _items.Add(new Carrier<T>(value, Watermark.Nothing));
        return this;
    }

    /// <summary>Adds a bare progress marker carrying only its watermark.</summary>
    /// <param name="watermark">The raw watermark to attach.</param>
    public CarrierSeq<T> Bare(long watermark)
    {
        _items.Add(new Carrier<T>(Watermark.From(watermark)));
        return this;
    }

    /// <summary>Adds a pre-built carrier envelope.</summary>
    /// <param name="carrier">The envelope to append.</param>
    public CarrierSeq<T> Item(Carrier<T> carrier)
    {
        _items.Add(carrier);
        return this;
    }
    
    private CarrierSeq() { }

    /// <summary>
    /// 
    /// </summary>
    /// <returns></returns>
    public static CarrierSeq<T> Create() => new();
    
    /// <summary>
    ///     Builds a carrier sequence from explicit <c>(value, watermark)</c> pairs, making the progress attached
    ///     to every item visible in the test.
    /// </summary>
    /// <param name="items">The <c>(value, raw watermark)</c> pairs to wrap into carriers.</param>
    public static CarrierSeq<T> CreateSeqValues(params IEnumerable<(T Item, long Watermark)> items)
    {
        var seq = new CarrierSeq<T>();

        foreach (var item in items)
            seq.Item(item.Item, item.Watermark);

        return seq;
    }

    /// <summary>Builds a carrier sequence from plain values without attached watermarks.</summary>
    /// <param name="items">The values to wrap into carriers.</param>
    public static CarrierSeq<T> CreateSeqValues(params IEnumerable<T> items)
    {
        var seq = new CarrierSeq<T>();

        foreach (var item in items)
            seq.Item(item);

        return seq;
    }

    /// <summary>Builds a carrier sequence of bare progress markers carrying only their watermarks.</summary>
    /// <param name="items">The raw watermarks to emit as bare carriers.</param>
    public static CarrierSeq<T> CreateSeqWatermarks(params IEnumerable<long> items)
    {
        var seq = new CarrierSeq<T>();

        foreach (var item in items)
            seq.Bare(item);

        return seq;
    }

    /// <inheritdoc/>
    public IEnumerator<Carrier<T>> GetEnumerator() => _items.GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
}
