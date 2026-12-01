using Steelax.Pufflow.Operators.Builders;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators;

public static partial class OperatorExtensions
{
    extension<T>(Fuse<IAsyncConsumator<T>> left)
    {
        /// <summary>
        /// 
        /// </summary>
        /// <returns></returns>
        [PublicAPI]
        public ChunkBuilder.AsyncConsumator<T> Chunking() => new(left);
    }
    
    extension<T>(Fuse<IAsyncConsumator<Carrier<T>>> left)
    {
        /// <summary>
        /// 
        /// </summary>
        /// <returns></returns>
        [PublicAPI]
        public ChunkBuilder.AsyncConsumatorCarrier<T> Chunking() => new(left);
    }
}