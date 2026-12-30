using JetBrains.Annotations;
using Steelax.Pufflow.Abstractions;
using Steelax.Pufflow.Sdk.Test.Common;
using Steelax.Toolkit.HighPerformance.Concurrency.Primitives;

namespace Steelax.Pufflow.Sdk.Test;

public static partial class TestFlowExtensions
{
    extension<T>(Fuse<IAsyncEnumerator<T>> left)
    {
        /// <summary>
        ///     Ends the stream in a test sink that drains items into the created <paramref name="queue"/>.
        /// </summary>
        /// <param name="queue">Receives the queue the pipeline writes into.</param>
        /// <param name="moveNext">An optional signal that gates each drain step.</param>
        [PublicAPI]
        public void Sink(out ReadOnlyQueue<T> queue, CompleteSignal? moveNext = null)
        {
            left.End(TestFlowSink<T>.AsyncEnumerator.Configure(queue = new ReadOnlyQueue<T>(), moveNext));
        }

        /// <summary>
        ///     Ends the stream in a test sink that discards the drained items.
        /// </summary>
        /// <param name="moveNext">An optional signal that gates each drain step.</param>
        [PublicAPI]
        public void Sink(CompleteSignal? moveNext = null)
        {
            left.End(TestFlowSink<T>.AsyncEnumerator.Configure(null, moveNext));
        }
    }
    
    /// <param name="left">The upstream fuse to terminate with the sink.</param>
    /// <typeparam name="T">The element type of the stream.</typeparam>
    extension<T>(Fuse<IAsyncConsumator<T>> left)
    {
        /// <summary>
        ///     Ends the stream in a test sink that drains items into the created <paramref name="queue"/>.
        /// </summary>
        /// <param name="queue">Receives the queue the pipeline writes into.</param>
        /// <param name="moveNext">An optional signal that gates each drain step.</param>
        [PublicAPI]
        public void Sink(out ReadOnlyQueue<T> queue, CompleteSignal? moveNext = null)
        {
            left.End(TestFlowSink<T>.AsyncConsumator.Configure(queue = new ReadOnlyQueue<T>(), moveNext));
        }

        /// <summary>
        ///     Ends the stream in a test sink that discards the drained items.
        /// </summary>
        /// <param name="moveNext">An optional signal that gates each drain step.</param>
        [PublicAPI]
        public void Sink(CompleteSignal? moveNext = null)
        {
            left.End(TestFlowSink<T>.AsyncConsumator.Configure(null, moveNext));
        }
    }
    
    /// <param name="left">The upstream fuse to terminate with the sink.</param>
    /// <typeparam name="T">The element type of the stream.</typeparam>
    extension<T>(Fuse<IConsumator<T>> left)
    {
        /// <summary>
        ///     Ends the stream in a test sink that drains items into the created <paramref name="queue"/>.
        /// </summary>
        /// <param name="queue">Receives the queue the pipeline writes into.</param>
        /// <param name="moveNext">An optional signal that gates each drain step.</param>
        [PublicAPI]
        public void Sink(out ReadOnlyQueue<T> queue, CompleteSignal? moveNext = null)
        {
            left.End(TestFlowSink<T>.Consumator.Configure(queue = new ReadOnlyQueue<T>(), moveNext));
        }

        /// <summary>
        ///     Ends the stream in a test sink that discards the drained items.
        /// </summary>
        /// <param name="moveNext">An optional signal that gates each drain step.</param>
        [PublicAPI]
        public void Sink(CompleteSignal? moveNext = null)
        {
            left.End(TestFlowSink<T>.Consumator.Configure(null, moveNext));
        }
    }
    
    /// <param name="left">The upstream fuse to terminate with the sink.</param>
    /// <typeparam name="T">The element type of the stream.</typeparam>
    extension<T>(Fuse<IAsyncProducator<T>> left)
    {
        /// <summary>
        ///     Ends the stream in a test sink that drains items into the created <paramref name="queue"/>.
        /// </summary>
        /// <param name="queue">Receives the queue the pipeline writes into.</param>
        /// <param name="notify">Whether the sink reports readiness to the producer.</param>
        /// <param name="moveNext">An optional signal that gates each drain step.</param>
        [PublicAPI]
        public void Sink(out ReadOnlyQueue<T> queue, bool notify = true, CompleteSignal? moveNext = null)
        {
            left.End(TestFlowSink<T>.AsyncProducator.Configure(queue = new ReadOnlyQueue<T>(), notify, moveNext));
        }

        /// <summary>
        ///     Ends the stream in a test sink that discards the drained items.
        /// </summary>
        /// <param name="notify">Whether the sink reports readiness to the producer.</param>
        /// <param name="moveNext">An optional signal that gates each drain step.</param>
        [PublicAPI]
        public void Sink(bool notify = true, CompleteSignal? moveNext = null)
        {
            left.End(TestFlowSink<T>.AsyncProducator.Configure(null, notify, moveNext));
        }
    }
    
    /// <param name="left">The upstream fuse to terminate with the sink.</param>
    /// <typeparam name="T">The element type of the stream.</typeparam>
    extension<T>(Fuse<IProducator<T>> left)
    {
        /// <summary>
        ///     Ends the stream in a test sink that drains items into the created <paramref name="queue"/>.
        /// </summary>
        /// <param name="queue">Receives the queue the pipeline writes into.</param>
        /// <param name="notify">Whether the sink reports readiness to the producer.</param>
        /// <param name="moveNext">An optional signal that gates each drain step.</param>
        [PublicAPI]
        public void Sink(out ReadOnlyQueue<T> queue, bool notify = true, CompleteSignal? moveNext = null)
        {
            left.End(TestFlowSink<T>.Producator.Configure(queue = new ReadOnlyQueue<T>(), notify, moveNext));
        }

        /// <summary>
        ///     Ends the stream in a test sink that discards the drained items.
        /// </summary>
        /// <param name="notify">Whether the sink reports readiness to the producer.</param>
        /// <param name="moveNext">An optional signal that gates each drain step.</param>
        [PublicAPI]
        public void Sink(bool notify = true, CompleteSignal? moveNext = null)
        {
            left.End(TestFlowSink<T>.Producator.Configure(null, notify, moveNext));
        }
    }
}