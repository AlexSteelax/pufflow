using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
// ReSharper disable ReplaceWithFieldKeyword

namespace Steelax.Pufflow.Operators.Warming;

/// <summary>
///     A single output item of the warming processor. Exactly one of four states is active: a passthrough
///     value, an accumulated group result, a completed warming notification for a key (without data), or a
///     completed warming result for a key with its warm data.
/// </summary>
/// <typeparam name="TKey">The key type used to partition the stream for warming.</typeparam>
/// <typeparam name="TValue">The passthrough value type.</typeparam>
/// <typeparam name="TGroup">The accumulated group result type.</typeparam>
/// <typeparam name="TWarm">The warming data type produced by a warming job.</typeparam>
[PublicAPI]
[StructLayout(LayoutKind.Auto)]
public readonly struct WarmOutput<TKey, TValue, TGroup, TWarm>
{
    private readonly TKey _key;
    private readonly TValue _value;
    private readonly TGroup _group;
    private readonly TWarm _warm;
    private readonly WarmOutputState _state;

    private WarmOutput(TKey key, TValue value, TGroup group, TWarm warm, WarmOutputState state)
    {
        _key = key;
        _value = value;
        _group = group;
        _warm = warm;
        _state = state;
    }

    /// <summary>The active variant of the item (the switch discriminator).</summary>
    [PublicAPI]
    public WarmOutputState State
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _state;
    }

    /// <summary>Builds a passthrough value item.</summary>
    /// <param name="value">The value forwarded unchanged.</param>
    [PublicAPI]
    public static WarmOutput<TKey, TValue, TGroup, TWarm> FromValue(TValue value) =>
        new(default!, value, default!, default!, WarmOutputState.Passthrough);

    /// <summary>Builds an accumulated group item.</summary>
    /// <param name="group">The group result produced for a key.</param>
    [PublicAPI]
    public static WarmOutput<TKey, TValue, TGroup, TWarm> Grouped(TGroup group) =>
        new(default!, default!, group, default!, WarmOutputState.Accumulated);

    /// <summary>Builds a warming notification for a key that produced no warm data.</summary>
    /// <param name="key">The key whose warming completed.</param>
    [PublicAPI]
    public static WarmOutput<TKey, TValue, TGroup, TWarm> Warmed(TKey key) =>
        new(key, default!, default!, default!, WarmOutputState.Warmed);

    /// <summary>Builds a warming result for a key that produced warm data.</summary>
    /// <param name="key">The key whose warming completed.</param>
    /// <param name="warm">The warm data produced for the key.</param>
    [PublicAPI]
    public static WarmOutput<TKey, TValue, TGroup, TWarm> Warmed(TKey key, TWarm warm) =>
        new(key, default!, default!, warm, WarmOutputState.WarmedValue);

    /// <summary>The passthrough value; valid when <see cref="State" /> is <see cref="WarmOutputState.Passthrough" />.</summary>
    [PublicAPI]
    public TValue Passthrough
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            ThrowIfNot(WarmOutputState.Passthrough);
            return _value;
        }
    }

    /// <summary>The accumulated group result; valid when <see cref="State" /> is <see cref="WarmOutputState.Accumulated" />.</summary>
    [PublicAPI]
    public TGroup Accumulated
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            ThrowIfNot(WarmOutputState.Accumulated);
            return _group;
        }
    }

    /// <summary>The key of the warming notification; valid when <see cref="State" /> is <see cref="WarmOutputState.Warmed" />.</summary>
    [PublicAPI]
    public TKey WarmedKey
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            ThrowIfNot(WarmOutputState.Warmed);
            return _key;
        }
    }

    /// <summary>The key with its warm data; valid when <see cref="State" /> is <see cref="WarmOutputState.WarmedValue" />.</summary>
    [PublicAPI]
    public KeyValuePair<TKey, TWarm> WarmedValue
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            ThrowIfNot(WarmOutputState.WarmedValue);
            return new KeyValuePair<TKey, TWarm>(_key, _warm);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void ThrowIfNot(WarmOutputState state)
    {
        if (_state != state)
            throw new InvalidOperationException("The item does not expose the requested state.");
    }
}

/// <summary>The active variant of a <see cref="WarmOutput{TKey,TValue,TGroup,TWarm}" /> item.</summary>
public enum WarmOutputState
{
    /// <summary>A passthrough value; <see cref="WarmOutput{TKey,TValue,TGroup,TWarm}.Passthrough" /> exposes it.</summary>
    Passthrough,

    /// <summary>An accumulated group result; <see cref="WarmOutput{TKey,TValue,TGroup,TWarm}.Accumulated" /> exposes it.</summary>
    Accumulated,

    /// <summary>A warming notification without warm data; <see cref="WarmOutput{TKey,TValue,TGroup,TWarm}.WarmedKey" /> exposes the key.</summary>
    Warmed,

    /// <summary>A warming result with its warm data; <see cref="WarmOutput{TKey,TValue,TGroup,TWarm}.WarmedValue" /> exposes the pair.</summary>
    WarmedValue
}
