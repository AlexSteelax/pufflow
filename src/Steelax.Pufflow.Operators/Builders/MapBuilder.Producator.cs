using Steelax.Pufflow.Operators.Transforms;
using Steelax.Pufflow.Progress;
using Steelax.TypeForge;

namespace Steelax.Pufflow.Operators.Builders;

public static partial class MapBuilder
{
    /// <summary>
    /// 
    /// </summary>
    /// <param name="left"></param>
    [TypeForgeBuilder]
    public readonly ref partial struct Producator<TSource>(Fuse<IProducator<TSource>> left)
    {
        [ConstructFor]
        [StepWith(0, nameof(Steps.To))]
        private Fuse<IProducator<TTarget>> InternalUse<[StepFor(0)] TTarget, TMapper>(TMapper mapper = default)
            where TMapper : struct, IMapper<TSource, TTarget> =>
            left.Next(BypassManyMapper<TSource, TTarget, MapAsManyMapper<TSource, TTarget, TMapper>>.Producator.Configure(new MapAsManyMapper<TSource, TTarget, TMapper>(mapper)));
        
        [ConstructFor]
        private Fuse<IProducator<TTarget>> InternalUseMany<TTarget, TMapper>(TMapper mapper = default)
            where TMapper : struct, IManyMapper<TSource, TTarget> =>
            left.Next(BypassManyMapper<TSource, TTarget, TMapper>.Producator.Configure(mapper));
    }
    
    /// <summary>
    /// 
    /// </summary>
    /// <param name="left"></param>
    /// <typeparam name="TSource"></typeparam>
    [TypeForgeBuilder]
    public readonly ref partial struct ProducatorCarrier<TSource>(Fuse<IProducator<Carrier<TSource>>> left)
    {
        [ConstructFor]
        [StepWith(0, nameof(Steps.To))]
        private Fuse<IProducator<Carrier<TTarget>>> InternalUse<[StepFor(0)] TTarget, TMapper>(TMapper mapper = default)
            where TMapper : struct, IMapper<TSource, TTarget> =>
            left.Next(BypassManyMapper<TSource, TTarget, MapAsManyMapper<TSource, TTarget, TMapper>>.ProducatorCarrier.Configure(new MapAsManyMapper<TSource, TTarget, TMapper>(mapper)));
        
        [ConstructFor]
        private Fuse<IProducator<Carrier<TTarget>>> InternalUseMany<TTarget, TMapper>(TMapper mapper = default)
            where TMapper : struct, IManyMapper<TSource, TTarget> =>
            left.Next(BypassManyMapper<TSource, TTarget, TMapper>.ProducatorCarrier.Configure(mapper));
    }
}