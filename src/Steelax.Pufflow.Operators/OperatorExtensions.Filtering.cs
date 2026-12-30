using Steelax.Pufflow.Operators.Transforms;
using Steelax.Pufflow.Progress;

namespace Steelax.Pufflow.Operators;

public static partial class OperatorExtensions
{
    #region Base filters
    
    extension<TSource>(Fuse<IAsyncProducator<TSource>> left)
    {
        /// <summary>
        ///     Drops values that fail the predicate.
        /// </summary>
        /// <param name="filter">The predicate instance, or <see langword="default"/> when stateless.</param>
        /// <typeparam name="TFilter">The predicate type (struct).</typeparam>
        /// <returns>The fused filter stage.</returns>
        public Fuse<IAsyncProducator<TSource>> FilterBy<TFilter>(TFilter filter = default)
            where TFilter : struct, IFilter<TSource>
            => left.Next(BypassFilter<TSource, TFilter>.AsyncProducator.Configure(filter));
    }
    
    extension<TSource>(Fuse<IProducator<TSource>> left)
    {
        /// <summary>
        ///     Drops values that fail the predicate.
        /// </summary>
        /// <param name="filter">The predicate instance, or <see langword="default"/> when stateless.</param>
        /// <typeparam name="TFilter">The predicate type (struct).</typeparam>
        /// <returns>The fused filter stage.</returns>
        public Fuse<IProducator<TSource>> FilterBy<TFilter>(TFilter filter = default)
            where TFilter : struct, IFilter<TSource>
            => left.Next(BypassFilter<TSource, TFilter>.Producator.Configure(filter));
    }
    
    extension<TSource>(Fuse<IAsyncConsumator<TSource>> left)
    {
        /// <summary>
        ///     Drops values that fail the predicate.
        /// </summary>
        /// <param name="filter">The predicate instance, or <see langword="default"/> when stateless.</param>
        /// <typeparam name="TFilter">The predicate type (struct).</typeparam>
        /// <returns>The fused filter stage.</returns>
        public Fuse<IAsyncConsumator<TSource>> FilterBy<TFilter>(TFilter filter = default)
            where TFilter : struct, IFilter<TSource>
            => left.Next(BypassFilter<TSource, TFilter>.AsyncConsumator.Configure(filter));
    }
    
    extension<TSource>(Fuse<IConsumator<TSource>> left)
    {
        /// <summary>
        ///     Drops values that fail the predicate.
        /// </summary>
        /// <param name="filter">The predicate instance, or <see langword="default"/> when stateless.</param>
        /// <typeparam name="TFilter">The predicate type (struct).</typeparam>
        /// <returns>The fused filter stage.</returns>
        public Fuse<IConsumator<TSource>> FilterBy<TFilter>(TFilter filter = default)
            where TFilter : struct, IFilter<TSource>
            => left.Next(BypassFilter<TSource, TFilter>.Consumator.Configure(filter));
    }
    
    #endregion
    
    #region Carrier filters
    
    extension<TSource>(Fuse<IAsyncProducator<Carrier<TSource>>> left)
    {
        /// <summary>
        ///     Drops values that fail the predicate; watermarks of dropped values pass through as bare progress,
        ///     so the stream's watermark never regresses.
        /// </summary>
        /// <param name="filter">The value predicate instance, or <see langword="default"/> when stateless.</param>
        /// <typeparam name="TFilter">The value predicate type (struct).</typeparam>
        /// <returns>The fused filter stage.</returns>
        public Fuse<IAsyncProducator<Carrier<TSource>>> FilterBy<TFilter>(TFilter filter = default)
            where TFilter : struct, IFilter<TSource>
            => left.Next(BypassFilter<TSource, TFilter>.AsyncProducatorCarrier.Configure(filter));
        
        /// <summary>
        ///     Drops envelopes that fail the predicate; the predicate decides on the whole
        ///     <see cref="Carrier{T}"/> (value and watermark).
        /// </summary>
        /// <param name="filter">The envelope predicate instance, or <see langword="default"/> when stateless.</param>
        /// <typeparam name="TFilter">The envelope predicate type (struct).</typeparam>
        /// <returns>The fused filter stage.</returns>
        public Fuse<IAsyncProducator<Carrier<TSource>>> SelfFilterBy<TFilter>(TFilter filter = default)
            where TFilter : struct, IFilter<Carrier<TSource>>
            => left.Next(BypassFilter<Carrier<TSource>, TFilter>.AsyncProducator.Configure(filter));
    }
    
    extension<TSource>(Fuse<IProducator<Carrier<TSource>>> left)
    {
        /// <summary>
        ///     Drops values that fail the predicate; watermarks of dropped values pass through as bare progress,
        ///     so the stream's watermark never regresses.
        /// </summary>
        /// <param name="filter">The value predicate instance, or <see langword="default"/> when stateless.</param>
        /// <typeparam name="TFilter">The value predicate type (struct).</typeparam>
        /// <returns>The fused filter stage.</returns>
        public Fuse<IProducator<Carrier<TSource>>> FilterBy<TFilter>(TFilter filter = default)
            where TFilter : struct, IFilter<TSource>
            => left.Next(BypassFilter<TSource, TFilter>.ProducatorCarrier.Configure(filter));
        
        /// <summary>
        ///     Drops envelopes that fail the predicate; the predicate decides on the whole
        ///     <see cref="Carrier{T}"/> (value and watermark).
        /// </summary>
        /// <param name="filter">The envelope predicate instance, or <see langword="default"/> when stateless.</param>
        /// <typeparam name="TFilter">The envelope predicate type (struct).</typeparam>
        /// <returns>The fused filter stage.</returns>
        public Fuse<IProducator<Carrier<TSource>>> SelfFilterBy<TFilter>(TFilter filter = default)
            where TFilter : struct, IFilter<Carrier<TSource>>
            => left.Next(BypassFilter<Carrier<TSource>, TFilter>.Producator.Configure(filter));
    }
    
    extension<TSource>(Fuse<IAsyncConsumator<Carrier<TSource>>> left)
    {
        /// <summary>
        ///     Drops values that fail the predicate; watermarks of dropped values pass through as bare progress,
        ///     so the stream's watermark never regresses.
        /// </summary>
        /// <param name="filter">The value predicate instance, or <see langword="default"/> when stateless.</param>
        /// <typeparam name="TFilter">The value predicate type (struct).</typeparam>
        /// <returns>The fused filter stage.</returns>
        public Fuse<IAsyncConsumator<Carrier<TSource>>> FilterBy<TFilter>(TFilter filter = default)
            where TFilter : struct, IFilter<TSource>
            => left.Next(BypassFilter<TSource, TFilter>.AsyncConsumatorCarrier.Configure(filter));
        
        /// <summary>
        ///     Drops envelopes that fail the predicate; the predicate decides on the whole
        ///     <see cref="Carrier{T}"/> (value and watermark).
        /// </summary>
        /// <param name="filter">The envelope predicate instance, or <see langword="default"/> when stateless.</param>
        /// <typeparam name="TFilter">The envelope predicate type (struct).</typeparam>
        /// <returns>The fused filter stage.</returns>
        public Fuse<IAsyncConsumator<Carrier<TSource>>> SelfFilterBy<TFilter>(TFilter filter = default)
            where TFilter : struct, IFilter<Carrier<TSource>>
            => left.Next(BypassFilter<Carrier<TSource>, TFilter>.AsyncConsumator.Configure(filter));
    }
    
    extension<TSource>(Fuse<IConsumator<Carrier<TSource>>> left)
    {
        /// <summary>
        ///     Drops values that fail the predicate; watermarks of dropped values pass through as bare progress,
        ///     so the stream's watermark never regresses.
        /// </summary>
        /// <param name="filter">The value predicate instance, or <see langword="default"/> when stateless.</param>
        /// <typeparam name="TFilter">The value predicate type (struct).</typeparam>
        /// <returns>The fused filter stage.</returns>
        public Fuse<IConsumator<Carrier<TSource>>> FilterBy<TFilter>(TFilter filter = default)
            where TFilter : struct, IFilter<TSource>
            => left.Next(BypassFilter<TSource, TFilter>.ConsumatorCarrier.Configure(filter));
        
        /// <summary>
        ///     Drops envelopes that fail the predicate; the predicate decides on the whole
        ///     <see cref="Carrier{T}"/> (value and watermark).
        /// </summary>
        /// <param name="filter">The envelope predicate instance, or <see langword="default"/> when stateless.</param>
        /// <typeparam name="TFilter">The envelope predicate type (struct).</typeparam>
        /// <returns>The fused filter stage.</returns>
        public Fuse<IConsumator<Carrier<TSource>>> SelfFilterBy<TFilter>(TFilter filter = default)
            where TFilter : struct, IFilter<Carrier<TSource>>
            => left.Next(BypassFilter<Carrier<TSource>, TFilter>.Consumator.Configure(filter));
    }
    
    #endregion
}