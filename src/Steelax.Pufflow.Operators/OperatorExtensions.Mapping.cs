using Steelax.Pufflow.Operators.Builders;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators;

public static partial class OperatorExtensions
{
    #region Base mapping
    
    extension<TSource>(Fuse<IAsyncProducator<TSource>> left)
    {
        /// <summary>
        /// 
        /// </summary>
        /// <returns></returns>
        public MapBuilder.AsyncProducator<TSource> Map() => new(left);
    }
    
    extension<TSource>(Fuse<IProducator<TSource>> left)
    {
        /// <summary>
        /// 
        /// </summary>
        /// <returns></returns>
        public MapBuilder.Producator<TSource> Map() => new(left);
    }
    
    extension<TSource>(Fuse<IAsyncConsumator<TSource>> left)
    {
        /// <summary>
        /// 
        /// </summary>
        /// <returns></returns>
        public MapBuilder.AsyncConsumator<TSource> Map() => new(left);
    }
    
    extension<TSource>(Fuse<IConsumator<TSource>> left)
    {
        /// <summary>
        /// 
        /// </summary>
        /// <returns></returns>
        public MapBuilder.Consumator<TSource> Map() => new(left);
    }
    
    #endregion
    
    #region Carrier mapping
    
    extension<TSource>(Fuse<IAsyncConsumator<Carrier<TSource>>> left)
    {
        /// <summary>
        /// 
        /// </summary>
        /// <returns></returns>
        public MapBuilder.AsyncConsumatorCarrier<TSource> Map() => new(left);
    }
    
    extension<TSource>(Fuse<IAsyncProducator<Carrier<TSource>>> left)
    {
        /// <summary>
        /// 
        /// </summary>
        /// <returns></returns>
        public MapBuilder.AsyncProducatorCarrier<TSource> Map() => new(left);
    }
    
    extension<TSource>(Fuse<IProducator<Carrier<TSource>>> left)
    {
        /// <summary>
        /// 
        /// </summary>
        /// <returns></returns>
        public MapBuilder.ProducatorCarrier<TSource> Map() => new(left);
    }
    
    extension<TSource>(Fuse<IConsumator<Carrier<TSource>>> left)
    {
        /// <summary>
        /// 
        /// </summary>
        /// <returns></returns>
        public MapBuilder.ConsumatorCarrier<TSource> Map() => new(left);
    }
    
    #endregion
}