using Steelax.Pufflow.Abstractions;
using Steelax.Pufflow.Adapters;
using Steelax.Pufflow.Progress;
using Steelax.Toolkit.HighPerformance.Primitives;

namespace Steelax.Pufflow;

public static partial class Adapter
{
    /// <inheritdoc cref="ObservableSpooler{T,TBuffer}"/>
    public static ObservableSpooler<T, RingBuffer<T>> GetObservableSpooler<T>(IAsyncProducator<T> producator, int capacity)
        => new(producator, new RingBuffer<T>(capacity));
    
    /// <inheritdoc cref="ObservableSpooler{T,TBuffer}"/>
    public static ObservableSpooler<Carrier<T>, CarrierRingBuffer<T>> GetObservableSpooler<T>(IAsyncProducator<Carrier<T>> producator, int capacity)
        => new(producator, new CarrierRingBuffer<T>(capacity));

    /// <inheritdoc cref="ObservableSpooler{T, TBuffer}"/>
    public static ObservableSpooler<T, SingleSlot<T>> GetObservableSpooler<T>(IAsyncProducator<T> producator)
        => new(producator, new SingleSlot<T>());
    
    /// <inheritdoc cref="ObservableSpooler{T, TBuffer}"/>
    public static ObservableSpooler<Carrier<T>, CarrierSingleSlot<T>> GetObservableSpooler<T>(IAsyncProducator<Carrier<T>> producator)
        => new(producator, new CarrierSingleSlot<T>());
}