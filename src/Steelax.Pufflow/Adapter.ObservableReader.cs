using Steelax.Pufflow.Abstractions;
using Steelax.Pufflow.Adapters;

namespace Steelax.Pufflow;

public static partial class Adapter
{
    /// <inheritdoc cref="ObservableReader{T}"/>
    public static ObservableReader<T> GetObservableReader<T>(IAsyncConsumator<T> consumator)
        where T : allows ref struct
        => new(consumator);
}