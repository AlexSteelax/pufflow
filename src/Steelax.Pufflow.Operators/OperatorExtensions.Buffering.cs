namespace Steelax.Pufflow.Operators;

public static partial class OperatorExtensions
{
    /// <summary>
    ///     Decouples a push producer from a pull consumer over a bounded passive buffer.
    /// </summary>
    /// <typeparam name="T">The element type flowing through the buffer.</typeparam>
    /// <param name="left">The upstream push source to decouple from the downstream pull consumer.</param>
    /// <param name="capacity">The maximum number of buffered values before the producer applies backpressure.</param>
    /// <returns>A source exposing the buffered stream as a pull (consumator) interface.</returns>
    public static Fuse<IAsyncConsumator<T>> Buffering<T>(this Fuse<IProducator<T>> left, int capacity) =>
        left.Next(Operators.Buffering.BypassBuffer<T>.Configure(capacity));
    
    /// <summary>
    ///     Decouples a push producer from a pull consumer over a bounded passive buffer.
    /// </summary>
    /// <typeparam name="T">The element type flowing through the buffer.</typeparam>
    /// <param name="left">The upstream push source to decouple from the downstream pull consumer.</param>
    /// <param name="capacity">The maximum number of buffered values before the producer applies backpressure.</param>
    /// <returns>A source exposing the buffered stream as a pull (consumator) interface.</returns>
    public static Fuse<IAsyncConsumator<T>> Buffering<T>(this Fuse<IAsyncProducator<T>> left, int capacity) =>
        left.Next(Operators.Buffering.BypassBuffer<T>.Configure(capacity));
}