using Confluent.Kafka;
using Steelax.Pufflow.Abstractions;
using Steelax.Pufflow.Common;
using Steelax.Pufflow.Progress;
using Steelax.TypeForge;

namespace Steelax.Pufflow.Operators.Kafka.Builders;

/// <summary>
///     Fluent builder of the Kafka consumer source, started by <c>OnKafkaSource(options)</c> on a
///     <see cref="FlowSource"/> and finished by the generated <c>Watch(...)</c> → <c>HandleExceptionWhen(...)</c>
///     → <c>CustomProviders(...)</c> → <c>Use(...)</c> chain.
/// </summary>
/// <param name="left">The flow source to attach the Kafka source stage to.</param>
/// <param name="options">The Kafka source options (lifecycle, progress windows, emergency buffer, timers).</param>
[TypeForgeBuilder]
public readonly ref partial struct KafkaSourceBuilder(FlowSource left, KafkaSourceOptions options)
{
    /// <summary>
    ///     The default error policy: transient and cluster-state errors are retried, everything else stops the source.
    /// </summary>
    public readonly Func<Exception, bool> DefaultErrorPolicy = static ex => ex switch
    {
        KafkaException kex when kex.Error.Code is
            ErrorCode.Local_AllBrokersDown or
            ErrorCode.Local_TimedOut or
            ErrorCode.Local_Transport or
            ErrorCode.RebalanceInProgress or
            ErrorCode.NotCoordinatorForGroup or
            ErrorCode.LeaderNotAvailable or
            ErrorCode.NotLeaderForPartition or
            ErrorCode.GroupCoordinatorNotAvailable => true,
        _ => false
    };
    
    // ReSharper disable once InconsistentNaming
    private readonly WatermarkProvider? DefaultWatermarkProvider = null;
    // ReSharper disable once InconsistentNaming
    private readonly TimeProvider? DefaultTimeProvider = null;
    
    [ConstructFor]
    [StepWith(0, "Watch")]
    [StepWith(1, "HandleExceptionWhen")]
    [StepWith(2, "CustomProviders")]
    private Fuse<IAsyncProducator<Carrier<ConsumeResult<TKey, TValue>>>> InternalUse<TKey, TValue>(
        IConsumer<TKey, TValue> consumer,
        [StepFor(0)] WatermarkTracker tracker,
        [StepFor(1), Preset(nameof(DefaultErrorPolicy))] Func<Exception, bool> errorPolicy,
        [StepFor(2), Preset(nameof(DefaultWatermarkProvider))] WatermarkProvider? watermarkProvider,
        [StepFor(2), Preset(nameof(DefaultTimeProvider))] TimeProvider? timeProvider)
    {
        var source = KafkaSource<TKey, TValue>.Configure(
            consumer,
            options,
            tracker,
            errorPolicy,
            watermarkProvider,
            timeProvider);
        
        return left.On(source);
    }
}

// internal class Example
// {
//     void Configure()
//     {
//         var flow = new FlowSource();
//
//         flow
//             .OnKafkaSource(new KafkaSourceOptions(60))
//             .Watch(WatermarkTracker.Create())
//             .HandleExceptionWhen(default)
//             .Use(default(IConsumer<Null, string>));
//     }
// }