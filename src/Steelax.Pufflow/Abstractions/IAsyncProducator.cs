namespace Steelax.Pufflow.Abstractions;

/// <summary>
///     Defines an asynchronous push producer. The async input (write) side of a dataflow component.
/// </summary>
/// <typeparam name="T">The type of values to produce.</typeparam>
[PublicAPI]
public interface IAsyncProducator<in T> : IProducator<T>
    where T : allows ref struct
{
    /// <summary>Waits asynchronously until the value can be written.</summary>
    ValueTask<bool> WaitToWriteAsync();
}