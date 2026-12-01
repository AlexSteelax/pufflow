using Steelax.Pufflow.Abstractions;
using Steelax.Pufflow.Adapters;
using Steelax.Pufflow.Progress;
using Steelax.Toolkit.HighPerformance.Primitives;

namespace Steelax.Pufflow;

public static partial class Adapter
{
    #region SingleSlot
    
    /// <inheritdoc cref="Pufflow.Adapters.AsyncSpooler{T,TBuffer}"/>
    public static AsyncSpooler<T, SingleSlot<T>> GetAsyncSpooler<T>(IAsyncProducator<T> producator)
        => new(producator, new SingleSlot<T>());
    
    /// <inheritdoc cref="Pufflow.Adapters.AsyncSpooler{T,TBuffer}"/>
    public static AsyncSpooler<Carrier<T>, CarrierSingleSlot<T>> GetAsyncSpooler<T>(IAsyncProducator<Carrier<T>> producator)
        => new(producator, new CarrierSingleSlot<T>());
    
    /// <inheritdoc cref="Pufflow.Adapters.Spooler{T,TBuffer}"/>
    public static Spooler<T, SingleSlot<T>> GetSpooler<T>(IProducator<T> producator)
        => new(producator, new SingleSlot<T>());
    
    /// <inheritdoc cref="Pufflow.Adapters.Spooler{T,TBuffer}"/>
    public static Spooler<Carrier<T>, CarrierSingleSlot<T>> GetSpooler<T>(IProducator<Carrier<T>> producator)
        => new(producator, new CarrierSingleSlot<T>());
    
    #endregion
    
    #region RingBuffer
    
    /// <inheritdoc cref="Pufflow.Adapters.AsyncSpooler{T,TBuffer}"/>
    public static AsyncSpooler<T, RingBuffer<T>> GetAsyncSpooler<T>(IAsyncProducator<T> producator, int capacity)
        => new(producator, new RingBuffer<T>(capacity));
    
    /// <inheritdoc cref="Pufflow.Adapters.AsyncSpooler{T,TBuffer}"/>
    public static AsyncSpooler<Carrier<T>, CarrierRingBuffer<T>> GetAsyncSpooler<T>(IAsyncProducator<Carrier<T>> producator, int capacity)
        => new(producator, new CarrierRingBuffer<T>(capacity));
    
    /// <inheritdoc cref="Pufflow.Adapters.Spooler{T,TBuffer}"/>
    public static Spooler<T, RingBuffer<T>> GetSpooler<T>(IProducator<T> producator, int capacity)
        => new(producator, new RingBuffer<T>(capacity));
    
    /// <inheritdoc cref="Pufflow.Adapters.Spooler{T,TBuffer}"/>
    public static Spooler<Carrier<T>, CarrierRingBuffer<T>> GetSpooler<T>(IProducator<Carrier<T>> producator, int capacity)
        => new(producator, new CarrierRingBuffer<T>(capacity));
    
    #endregion
}