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
        /// 
        /// </summary>
        /// <param name="queue"></param>
        /// <param name="moveNext"></param>
        [PublicAPI]
        public void Sink(out ReadOnlyQueue<T> queue, CompleteSignal? moveNext = null)
        {
            left.End(TestFlowSink<T>.AsyncEnumerator.Configure(queue = new ReadOnlyQueue<T>(), moveNext));
        }

        /// <summary>
        /// 
        /// </summary>
        /// <param name="moveNext"></param>
        [PublicAPI]
        public void Sink(CompleteSignal? moveNext = null)
        {
            left.End(TestFlowSink<T>.AsyncEnumerator.Configure(null, moveNext));
        }
    }
    
    /// <param name="left"></param>
    /// <typeparam name="T"></typeparam>
    extension<T>(Fuse<IAsyncConsumator<T>> left)
    {
        /// <summary>
        /// 
        /// </summary>
        /// <param name="queue"></param>
        /// <param name="moveNext"></param>
        [PublicAPI]
        public void Sink(out ReadOnlyQueue<T> queue, CompleteSignal? moveNext = null)
        {
            left.End(TestFlowSink<T>.AsyncConsumator.Configure(queue = new ReadOnlyQueue<T>(), moveNext));
        }

        /// <summary>
        /// 
        /// </summary>
        /// <param name="moveNext"></param>
        [PublicAPI]
        public void Sink(CompleteSignal? moveNext = null)
        {
            left.End(TestFlowSink<T>.AsyncConsumator.Configure(null, moveNext));
        }
    }
    
    /// <param name="left"></param>
    /// <typeparam name="T"></typeparam>
    extension<T>(Fuse<IConsumator<T>> left)
    {
        /// <summary>
        /// 
        /// </summary>
        /// <param name="queue"></param>
        /// <param name="moveNext"></param>
        [PublicAPI]
        public void Sink(out ReadOnlyQueue<T> queue, CompleteSignal? moveNext = null)
        {
            left.End(TestFlowSink<T>.Consumator.Configure(queue = new ReadOnlyQueue<T>(), moveNext));
        }

        /// <summary>
        /// 
        /// </summary>
        /// <param name="moveNext"></param>
        [PublicAPI]
        public void Sink(CompleteSignal? moveNext = null)
        {
            left.End(TestFlowSink<T>.Consumator.Configure(null, moveNext));
        }
    }
    
    /// <param name="left"></param>
    /// <typeparam name="T"></typeparam>
    extension<T>(Fuse<IAsyncProducator<T>> left)
    {
        /// <summary>
        /// 
        /// </summary>
        /// <param name="queue"></param>
        /// <param name="notify"></param>
        /// <param name="moveNext"></param>
        [PublicAPI]
        public void Sink(out ReadOnlyQueue<T> queue, bool notify = true, CompleteSignal? moveNext = null)
        {
            left.End(TestFlowSink<T>.AsyncProducator.Configure(queue = new ReadOnlyQueue<T>(), notify, moveNext));
        }

        /// <summary>
        /// 
        /// </summary>
        /// <param name="notify"></param>
        /// <param name="moveNext"></param>
        [PublicAPI]
        public void Sink(bool notify = true, CompleteSignal? moveNext = null)
        {
            left.End(TestFlowSink<T>.AsyncProducator.Configure(null, notify, moveNext));
        }
    }
    
    /// <param name="left"></param>
    /// <typeparam name="T"></typeparam>
    extension<T>(Fuse<IProducator<T>> left)
    {
        /// <summary>
        /// 
        /// </summary>
        /// <param name="queue"></param>
        /// <param name="notify"></param>
        /// <param name="moveNext"></param>
        [PublicAPI]
        public void Sink(out ReadOnlyQueue<T> queue, bool notify = true, CompleteSignal? moveNext = null)
        {
            left.End(TestFlowSink<T>.Producator.Configure(queue = new ReadOnlyQueue<T>(), notify, moveNext));
        }

        /// <summary>
        /// 
        /// </summary>
        /// <param name="notify"></param>
        /// <param name="moveNext"></param>
        [PublicAPI]
        public void Sink(bool notify = true, CompleteSignal? moveNext = null)
        {
            left.End(TestFlowSink<T>.Producator.Configure(null, notify, moveNext));
        }
    }
}