using Steelax.Pufflow.Abstractions;
using Steelax.Pufflow.Adapters;

namespace Steelax.Pufflow;

public static partial class Adapter
{
    /// <inheritdoc cref="ObservableWriter{T}"/>
    public static ObservableWriter<T> GetObservableWriter<T>(IAsyncProducator<T> producator)
        where T : allows ref struct
        => new(producator);
}