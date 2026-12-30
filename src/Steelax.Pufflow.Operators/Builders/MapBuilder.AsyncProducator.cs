using Steelax.Pufflow.Operators.Transforms;
using Steelax.Pufflow.Progress;
using Steelax.TypeForge;

namespace Steelax.Pufflow.Operators.Builders;

public static partial class MapBuilder
{
    /// <summary>
    ///     Fluent chain of the map operator started by <c>Map()</c> on a <see cref="Fuse{T}"/> of
    ///     <see cref="IAsyncProducator{T}"/>: maps each element with an <see cref="IMapper{TIn,TOut}"/> or
    ///     an <see cref="IManyMapper{TIn,TOut}"/>.
    /// </summary>
    /// <param name="left">The upstream producator fuse to append the map stage to.</param>
    /// <typeparam name="TSource">The type of the input elements.</typeparam>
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
    ///     Fluent chain of the map operator started by <c>Map()</c> on a <see cref="Fuse{T}"/> of
    ///     <see cref="IAsyncProducator{T}"/> carrying <see cref="Carrier{T}"/> envelopes: maps each element
    ///     with an <see cref="IMapper{TIn,TOut}"/> or an <see cref="IManyMapper{TIn,TOut}"/>, preserving the
    ///     envelope watermark.
    /// </summary>
    /// <param name="left">The upstream producator fuse to append the map stage to.</param>
    /// <typeparam name="TSource">The type of the input elements.</typeparam>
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