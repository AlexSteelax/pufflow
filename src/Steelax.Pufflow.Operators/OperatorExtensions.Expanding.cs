#pragma warning disable CS1591
using Steelax.Pufflow.Operators.Transforms;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators;

public static partial class OperatorExtensions
{
    #region consumator

    extension<TSource>(Fuse<IAsyncConsumator<Carrier<TSource>>> left)
    {
        [PublicAPI]
        public Fuse<IAsyncConsumator<Carrier<TTarget>>> Expand<TTarget, TMapper>(TMapper mapper = default)
            where TMapper: struct, IManyMapper<TSource, TTarget>
            => left.Next(BypassManyMapper<TSource, TTarget, TMapper>.AsyncConsumatorCarrier.Configure(mapper));
    }

    extension<TSource>(Fuse<IConsumator<Carrier<TSource>>> left)
    {
        [PublicAPI]
        public Fuse<IConsumator<Carrier<TTarget>>> Expand<TTarget, TMapper>(TMapper mapper = default)
            where TMapper: struct, IManyMapper<TSource, TTarget>
            => left.Next(BypassManyMapper<TSource, TTarget, TMapper>.ConsumatorCarrier.Configure(mapper));
    }
    
    extension<TSource>(Fuse<IAsyncProducator<Carrier<TSource>>> left)
    {
        [PublicAPI]
        public Fuse<IAsyncProducator<Carrier<TTarget>>> Expand<TTarget, TMapper>(TMapper mapper = default)
            where TMapper: struct, IManyMapper<TSource, TTarget>
            => left.Next(BypassManyMapper<TSource, TTarget, TMapper>.AsyncProducatorCarrier.Configure(mapper));
    }

    extension<TSource>(Fuse<IProducator<Carrier<TSource>>> left)
    {
        [PublicAPI]
        public Fuse<IProducator<Carrier<TTarget>>> Expand<TTarget, TMapper>(TMapper mapper = default)
            where TMapper: struct, IManyMapper<TSource, TTarget>
            => left.Next(BypassManyMapper<TSource, TTarget, TMapper>.ProducatorCarrier.Configure(mapper));
    }

    #endregion
}