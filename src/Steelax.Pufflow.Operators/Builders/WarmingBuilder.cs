using Microsoft.Extensions.ObjectPool;
using Steelax.Pufflow.Operators.Grouping;
using Steelax.Pufflow.Operators.Transforms;
using Steelax.Pufflow.Operators.Warming;
using Steelax.Pufflow.Progress;
using Steelax.TypeForge;

namespace Steelax.Pufflow.Operators.Builders;

/// <summary>
///     Fluent chain of the warming operator started by <c>Warming(options)</c> on a <see cref="Fuse{T}"/>
///     of <see cref="IAsyncConsumator{T}"/> carrying <see cref="Carrier{T}"/> envelopes: warms the stream in
///     key segments (via background jobs) before forwarding values downstream. Finished by the generated
///     <c>For(...)</c> → <c>Of(...)</c> → <c>Use(...)</c> chain, which emits
///     <see cref="WarmOutput{TKey,TValue,TGroup,TWarm}"/> envelopes.
/// </summary>
/// <param name="left">The upstream consumator fuse to append the warming stage to.</param>
/// <param name="options">Numeric and timing configuration for the warming machinery.</param>
/// <typeparam name="TValue">The type of input values.</typeparam>
[TypeForgeBuilder]
public readonly ref partial struct WarmingBuilder<TValue>(Fuse<IAsyncConsumator<Carrier<TValue>>> left, WarmOptions options)
{
    [ConstructFor]
    [StepWith(0, "For")]
    [StepWith(1, "Of")]
    [StepWith(2, "Use")]
    private Fuse<IAsyncProducator<Carrier<WarmOutput<TKey, TValue, TGroup, TWarm>>>> InternalPrefetch<
        [StepFor(0)] TKey,
        [StepFor(1), Preset(nameof(TValue))] TGroup,
        [StepFor(1)] TWarm,
        [StepFor(2)] TKeySelector,
        [StepFor(2)] TAccumulator>(
        IJobFactory<TKey, TWarm> jobFactory,
        IWarmPolicy<TKey> policy)
        where TKeySelector : struct, IMapper<TValue, TKey>, IHashProvider<TKey>
        where TAccumulator : IWeightedBuffer<TValue, TGroup>, IResettable, new()
    {
        var pipe = BypassWarming<TKey, TValue, TGroup, TWarm, TKeySelector, TAccumulator>.Configure(
            default,
            options,
            policy,
            jobFactory);

        return left.Next(pipe);
    }
}