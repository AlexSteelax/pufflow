using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using JinShil.MixinSourceGenerator;
using Steelax.Pufflow.Abstractions;

namespace Steelax.Pufflow.Adapters;

/// <summary>
///     A bound peek/ack cursor over a synchronous pull consumator: it holds the <em>current</em> value so
///     repeated reads return the same item until it is acknowledged (<see cref="Ack"/>), which advances to the
///     next source value. This is the read-side analogue of an acknowledgement latch.
/// </summary>
/// <typeparam name="T">The value type flowing through the consumator.</typeparam>
/// <typeparam name="TConsumator">The concrete synchronous pull consumator type.</typeparam>
[PublicAPI]
public struct Cursor<T, TConsumator>
    where TConsumator : IConsumator<T>
{
    [MixinIgnore] private TConsumator _instance;
    
    /// <summary>The underlying consumator; exposed by reference so composed wrappers can reach and mutate it.</summary>
    [MixinIgnore, UnscopedRef] public ref TConsumator GetPinnableReference() => ref _instance;
    
    private T _value;
    private bool _occupied;

    /// <summary>Binds the cursor to the consumator and initializes to an empty (no pending item) state.</summary>
    /// <param name="consumator">The pull consumator read through the cursor.</param>
    public Cursor(TConsumator consumator)
    {
        _instance = consumator;
        _value = default!;
        _occupied = false;
    }

    /// <summary>
    ///     Peeks the current value: returns the held (unacknowledged) item, or reads and holds the next one
    ///     from the consumator when no item is pending.
    /// </summary>
    /// <param name="value">The current value, when available.</param>
    /// <returns><see langword="true"/> when a value is available; otherwise, <see langword="false"/>.</returns>
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryPeek([MaybeNullWhen(false)] out T value)
    {
        if (_occupied)
        {
            value = _value;
            return true;
        }
        
        if (_instance.TryRead(out value))
        {
            _value = value;
            _occupied = true;
            return true;
        }

        value = default!;
        return false;
    }

    /// <summary>
    ///     Acknowledges the current value (clears the pending latch), so the next <see cref="TryPeek"/> reads a
    ///     fresh value from the consumator.
    /// </summary>
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Ack()
    {
        _value = default!;
        _occupied = false;
    }

    /// <summary>Indicates whether the underlying consumator has ended and no value is pending.</summary>
    [PublicAPI]
    public bool IsCompleted
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => !_occupied && _instance.IsCompleted;
    }
}

/// <summary>
///     An asynchronous peek/ack cursor: the <see cref="Cursor{T,TConsumator}"/> members are mixed in, and the
///     asynchronous wait is added so a consumer can wait for the next item (or completion) without spinning.
/// </summary>
/// <typeparam name="T">The value type flowing through the consumator.</typeparam>
/// <typeparam name="TConsumator">The concrete asynchronous pull consumator type.</typeparam>
[PublicAPI]
[Mixin(typeof(Cursor<,>))]
[StructLayout(LayoutKind.Auto)]
public partial struct AsyncCursor<T, TConsumator>
    where TConsumator : IAsyncConsumator<T>
{
    [MixinIgnore] private TConsumator _instance;
    
    /// <inheritdoc cref="Cursor{T, TConsumator}.GetPinnableReference()"/>
    [MixinIgnore, UnscopedRef] public ref TConsumator GetPinnableReference() => ref _instance;
    
    /// <summary>Binds the cursor to the consumator and initializes to an empty (no pending item) state.</summary>
    /// <param name="consumator">The pull consumator read through the cursor.</param>
    internal AsyncCursor(TConsumator consumator)
    {
        _instance = consumator;
        _value = default!;
        _occupied = false;
    }

    /// <summary>
    ///     Waits until a value is available (or the held item is pending) or the stream ends.
    /// </summary>
    /// <returns><see langword="true"/> when a value is ready; <see langword="false"/> at end of stream.</returns>
    [PublicAPI]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public readonly ValueTask<bool> WaitToReadAsync()
    {
        return _occupied ? ValueTask.FromResult(true) : _instance.WaitToReadAsync();
    }
}

/// <inheritdoc cref="Cursor{T, TConsumator}"/>
[PublicAPI]
[Mixin(typeof(Cursor<,>))]
[StructLayout(LayoutKind.Auto)]
public partial struct Cursor<T>
{
    [MixinIgnore] private readonly IConsumator<T> _instance;
    
    /// <inheritdoc cref="Cursor{T, TConsumator}.GetPinnableReference()"/>
    [MixinIgnore, UnscopedRef] public readonly ref readonly IConsumator<T> GetPinnableReference() => ref _instance;
    
    /// <inheritdoc cref="Cursor{T, TConsumator}(TConsumator)"/>
    internal Cursor(IConsumator<T> consumator)
    {
        _instance = consumator;
        _value = default!;
        _occupied = false;
    }
}

/// <inheritdoc cref="AsyncCursor{T, TConsumator}"/>
[PublicAPI]
[Mixin(typeof(Cursor<>))]
[Mixin(typeof(AsyncCursor<,>))]
[StructLayout(LayoutKind.Auto)]
public partial struct AsyncCursor<T>
{
    [MixinIgnore] private readonly IAsyncConsumator<T> _instance;
    
    /// <inheritdoc cref="Cursor{T, TConsumator}.GetPinnableReference()"/>
    [MixinIgnore, UnscopedRef] public readonly ref readonly IAsyncConsumator<T> GetPinnableReference() => ref _instance;
    
    /// <inheritdoc cref="AsyncCursor{T, TConsumator}(TConsumator)"/>
    internal AsyncCursor(IAsyncConsumator<T> consumator)
    {
        _instance = consumator;
        _value = default!;
        _occupied = false;
    }
}