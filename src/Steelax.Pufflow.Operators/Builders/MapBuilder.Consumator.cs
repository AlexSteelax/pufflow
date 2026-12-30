using Steelax.Pufflow.Operators.Transforms;
using Steelax.Pufflow.Progress;
using Steelax.TypeForge;

namespace Steelax.Pufflow.Operators.Builders;

public static partial class MapBuilder
{
    /// <summary>
    ///     Fluent chain of the map operator started by <c>Map()</c> on a <see cref="Fuse{T}"/> of
    ///     <see cref="IConsumator{T}"/>: maps each element with an <see cref="IMapper{TIn,TOut}"/> or an
    ///     <see cref="IManyMapper{TIn,TOut}"/>.
    /// </summary>
    /// <param name="left">The upstream consumator fuse to append the map stage to.</param>
    /// <typeparam name="TSource">The type of the input elements.</typeparam>
    [TypeForgeBuilder]
    public readonly ref partial struct Consumator<TSource>(Fuse<IConsumator<TSource>> left)
    {
        [ConstructFor]
        [StepWith(0, nameof(Steps.To))]
        private Fuse<IConsumator<TTarget>> InternalUse<[StepFor(0)] TTarget, TMapper>(TMapper mapper = default)
            where TMapper : struct, IMapper<TSource, TTarget> =>
            left.Next(BypassManyMapper<TSource, TTarget, MapAsManyMapper<TSource, TTarget, TMapper>>.Consumator.Configure(new MapAsManyMapper<TSource, TTarget, TMapper>(mapper)));
        
        [ConstructFor]
        private Fuse<IConsumator<TTarget>> InternalUseMany<TTarget, TMapper>(TMapper mapper = default)
            where TMapper : struct, IManyMapper<TSource, TTarget> =>
            left.Next(BypassManyMapper<TSource, TTarget, TMapper>.Consumator.Configure(mapper));
    }
    
    /// <summary>
    ///     Fluent chain of the map operator started by <c>Map()</c> on a <see cref="Fuse{T}"/> of
    ///     <see cref="IConsumator{T}"/> carrying <see cref="Carrier{T}"/> envelopes: maps each element with
    ///     an <see cref="IMapper{TIn,TOut}"/> or an <see cref="IManyMapper{TIn,TOut}"/>, preserving the
    ///     envelope watermark.
    /// </summary>
    /// <param name="left">The upstream consumator fuse to append the map stage to.</param>
    /// <typeparam name="TSource">The type of the input elements.</typeparam>
    [TypeForgeBuilder]
    public readonly ref partial struct ConsumatorCarrier<TSource>(Fuse<IConsumator<Carrier<TSource>>> left)
    {
        [ConstructFor]
        [StepWith(0, nameof(Steps.To))]
        private Fuse<IConsumator<Carrier<TTarget>>> InternalUse<[StepFor(0)] TTarget, TMapper>(TMapper mapper = default)
            where TMapper : struct, IMapper<TSource, TTarget> =>
            left.Next(BypassManyMapper<TSource, TTarget, MapAsManyMapper<TSource, TTarget, TMapper>>.ConsumatorCarrier.Configure(new MapAsManyMapper<TSource, TTarget, TMapper>(mapper)));
        
        [ConstructFor]
        private Fuse<IConsumator<Carrier<TTarget>>> InternalUseMany<TTarget, TMapper>(TMapper mapper = default)
            where TMapper : struct, IManyMapper<TSource, TTarget> =>
            left.Next(BypassManyMapper<TSource, TTarget, TMapper>.ConsumatorCarrier.Configure(mapper));
    }
}