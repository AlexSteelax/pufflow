using Microsoft.Extensions.ObjectPool;
using Steelax.Pufflow.Operators.Grouping;
using Steelax.Pufflow.Operators.Transforms;
using Steelax.Pufflow.Operators.Warming;
using Steelax.Pufflow.Progress;
using Steelax.TypeForge;

namespace Steelax.Pufflow.Operators.Builders;

/// <summary>
/// 
/// </summary>
/// <param name="left"></param>
/// <param name="options"></param>
/// <typeparam name="TValue"></typeparam>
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