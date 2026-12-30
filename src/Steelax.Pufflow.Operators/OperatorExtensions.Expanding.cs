using Steelax.Pufflow.Operators.Transforms;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators;

public static partial class OperatorExtensions
{
    #region consumator

    extension<TSource>(Fuse<IAsyncConsumator<Carrier<TSource>>> left)
    {
        /// <summary>
        ///     Expands each value into zero or more values with an <see cref="IManyMapper{TIn,TOut}"/>,
        ///     preserving the envelope watermark.
        /// </summary>
        /// <param name="mapper">The mapper instance, or <see langword="default"/> when stateless.</param>
        /// <typeparam name="TTarget">The type of the expanded values.</typeparam>
        /// <typeparam name="TMapper">The one-to-many mapper type (struct).</typeparam>
        /// <returns>The fused stage over the expanded stream.</returns>
        [PublicAPI]
        public Fuse<IAsyncConsumator<Carrier<TTarget>>> Expand<TTarget, TMapper>(TMapper mapper = default)
            where TMapper: struct, IManyMapper<TSource, TTarget>
            => left.Next(BypassManyMapper<TSource, TTarget, TMapper>.AsyncConsumatorCarrier.Configure(mapper));
    }

    extension<TSource>(Fuse<IConsumator<Carrier<TSource>>> left)
    {
        /// <summary>
        ///     Expands each value into zero or more values with an <see cref="IManyMapper{TIn,TOut}"/>,
        ///     preserving the envelope watermark.
        /// </summary>
        /// <param name="mapper">The mapper instance, or <see langword="default"/> when stateless.</param>
        /// <typeparam name="TTarget">The type of the expanded values.</typeparam>
        /// <typeparam name="TMapper">The one-to-many mapper type (struct).</typeparam>
        /// <returns>The fused stage over the expanded stream.</returns>
        [PublicAPI]
        public Fuse<IConsumator<Carrier<TTarget>>> Expand<TTarget, TMapper>(TMapper mapper = default)
            where TMapper: struct, IManyMapper<TSource, TTarget>
            => left.Next(BypassManyMapper<TSource, TTarget, TMapper>.ConsumatorCarrier.Configure(mapper));
    }
    
    extension<TSource>(Fuse<IAsyncProducator<Carrier<TSource>>> left)
    {
        /// <summary>
        ///     Expands each value into zero or more values with an <see cref="IManyMapper{TIn,TOut}"/>,
        ///     preserving the envelope watermark.
        /// </summary>
        /// <param name="mapper">The mapper instance, or <see langword="default"/> when stateless.</param>
        /// <typeparam name="TTarget">The type of the expanded values.</typeparam>
        /// <typeparam name="TMapper">The one-to-many mapper type (struct).</typeparam>
        /// <returns>The fused stage over the expanded stream.</returns>
        [PublicAPI]
        public Fuse<IAsyncProducator<Carrier<TTarget>>> Expand<TTarget, TMapper>(TMapper mapper = default)
            where TMapper: struct, IManyMapper<TSource, TTarget>
            => left.Next(BypassManyMapper<TSource, TTarget, TMapper>.AsyncProducatorCarrier.Configure(mapper));
    }

    extension<TSource>(Fuse<IProducator<Carrier<TSource>>> left)
    {
        /// <summary>
        ///     Expands each value into zero or more values with an <see cref="IManyMapper{TIn,TOut}"/>,
        ///     preserving the envelope watermark.
        /// </summary>
        /// <param name="mapper">The mapper instance, or <see langword="default"/> when stateless.</param>
        /// <typeparam name="TTarget">The type of the expanded values.</typeparam>
        /// <typeparam name="TMapper">The one-to-many mapper type (struct).</typeparam>
        /// <returns>The fused stage over the expanded stream.</returns>
        [PublicAPI]
        public Fuse<IProducator<Carrier<TTarget>>> Expand<TTarget, TMapper>(TMapper mapper = default)
            where TMapper: struct, IManyMapper<TSource, TTarget>
            => left.Next(BypassManyMapper<TSource, TTarget, TMapper>.ProducatorCarrier.Configure(mapper));
    }

    #endregion
}