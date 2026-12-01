using Steelax.Pufflow.Abstractions;
using Steelax.Pufflow.Adapters;

namespace Steelax.Pufflow;

public static partial class Adapter
{
    /// <inheritdoc cref="Pufflow.Adapters.AsyncCursor{T}"/>
    public static AsyncCursor<T> GetAsyncCursor<T>(IAsyncConsumator<T> consumator)
        => new(consumator);
    
    /// <inheritdoc cref="Pufflow.Adapters.Cursor{T}"/>
    public static Cursor<T> GetCursor<T>(IConsumator<T> consumator)
        => new(consumator);
    
    /// <inheritdoc cref="Cursor{T, TConsumator}"/>
    public static Cursor<T, TConsumator> GetCursor<T, TConsumator>(TConsumator consumator)
        where TConsumator : IConsumator<T>
        => new(consumator);
}