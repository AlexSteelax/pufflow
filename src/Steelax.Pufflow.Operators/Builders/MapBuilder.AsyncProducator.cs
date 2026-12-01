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
    public readonly ref partial struct AsyncProducator<TSource>(Fuse<IAsyncProducator<TSource>> left)
    {
        [ConstructFor]
        [StepWith(0, nameof(Steps.To))]
        private Fuse<IAsyncProducator<TTarget>> InternalUse<[StepFor(0)] TTarget, TMapper>(TMapper mapper = default)
            where TMapper : struct, IMapper<TSource, TTarget> =>
            left.Next(BypassManyMapper<TSource, TTarget, MapAsManyMapper<TSource, TTarget, TMapper>>.AsyncProducator.Configure(new MapAsManyMapper<TSource, TTarget, TMapper>(mapper)));
        
        [ConstructFor]
        private Fuse<IAsyncProducator<TTarget>> InternalUseMany<TTarget, TMapper>(TMapper mapper = default)
            where TMapper : struct, IManyMapper<TSource, TTarget> =>
            left.Next(BypassManyMapper<TSource, TTarget, TMapper>.AsyncProducator.Configure(mapper));
    }
    
    /// <summary>
    /// 
    /// </summary>
    /// <param name="left"></param>
    /// <typeparam name="TSource"></typeparam>
    [TypeForgeBuilder]
    public readonly ref partial struct AsyncProducatorCarrier<TSource>(Fuse<IAsyncProducator<Carrier<TSource>>> left)
    {
        [ConstructFor]
        [StepWith(0, nameof(Steps.To))]
        private Fuse<IAsyncProducator<Carrier<TTarget>>> InternalUse<[StepFor(0)] TTarget, TMapper>(TMapper mapper = default)
            where TMapper : struct, IMapper<TSource, TTarget> =>
            left.Next(BypassManyMapper<TSource, TTarget, MapAsManyMapper<TSource, TTarget, TMapper>>.AsyncProducatorCarrier.Configure(new MapAsManyMapper<TSource, TTarget, TMapper>(mapper)));
        
        [ConstructFor]
        private Fuse<IAsyncProducator<Carrier<TTarget>>> InternalUseMany<TTarget, TMapper>(TMapper mapper = default)
            where TMapper : struct, IManyMapper<TSource, TTarget> =>
            left.Next(BypassManyMapper<TSource, TTarget, TMapper>.AsyncProducatorCarrier.Configure(mapper));
    }
}