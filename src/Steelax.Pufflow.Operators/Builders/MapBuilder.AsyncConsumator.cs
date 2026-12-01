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
    public readonly ref partial struct AsyncConsumator<TSource>(Fuse<IAsyncConsumator<TSource>> left)
    {
        [ConstructFor]
        [StepWith(0, nameof(Steps.To))]
        private Fuse<IAsyncConsumator<TTarget>> InternalUse<[StepFor(0)] TTarget, TMapper>(TMapper mapper = default)
            where TMapper : struct, IMapper<TSource, TTarget> =>
            left.Next(BypassManyMapper<TSource, TTarget, MapAsManyMapper<TSource, TTarget, TMapper>>.AsyncConsumator.Configure(new MapAsManyMapper<TSource, TTarget, TMapper>(mapper)));
        
        [ConstructFor]
        private Fuse<IAsyncConsumator<TTarget>> InternalUseMany<TTarget, TMapper>(TMapper mapper = default)
            where TMapper : struct, IManyMapper<TSource, TTarget> =>
            left.Next(BypassManyMapper<TSource, TTarget, TMapper>.AsyncConsumator.Configure(mapper));
    }
    
    /// <summary>
    /// 
    /// </summary>
    /// <param name="left"></param>
    /// <typeparam name="TSource"></typeparam>
    [TypeForgeBuilder]
    public readonly ref partial struct AsyncConsumatorCarrier<TSource>(Fuse<IAsyncConsumator<Carrier<TSource>>> left)
    {
        [ConstructFor]
        [StepWith(0, nameof(Steps.To))]
        private Fuse<IAsyncConsumator<Carrier<TTarget>>> InternalUse<[StepFor(0)] TTarget, TMapper>(TMapper mapper = default)
            where TMapper : struct, IMapper<TSource, TTarget> =>
            left.Next(BypassManyMapper<TSource, TTarget, MapAsManyMapper<TSource, TTarget, TMapper>>.AsyncConsumatorCarrier.Configure(new MapAsManyMapper<TSource, TTarget, TMapper>(mapper)));
        
        [ConstructFor]
        private Fuse<IAsyncConsumator<Carrier<TTarget>>> InternalUseMany<TTarget, TMapper>(TMapper mapper = default)
            where TMapper : struct, IManyMapper<TSource, TTarget> =>
            left.Next(BypassManyMapper<TSource, TTarget, TMapper>.AsyncConsumatorCarrier.Configure(mapper));
    }
}