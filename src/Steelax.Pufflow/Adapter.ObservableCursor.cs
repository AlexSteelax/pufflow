using Steelax.Pufflow.Abstractions;
using Steelax.Pufflow.Adapters;

namespace Steelax.Pufflow;

public static partial class Adapter
{
    /// <inheritdoc cref="ObservableCursor{T}"/>
    public static ObservableCursor<T> GetObservableCursor<T>(IAsyncConsumator<T> consumator)
        => new(consumator);
}