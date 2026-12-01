// using Steelax.Pufflow.Progress;
// using Steelax.TypeForge;
//
// namespace Steelax.Pufflow.Operators.Builders;
//
// /// <summary>
// ///     Fluent chain of the periodic-runner stage started by <c>PeriodicRunner(handler)</c> and finished by
// ///     <see cref="Every" />.
// /// </summary>
// /// <typeparam name="T">The carried value element type.</typeparam>
// [TypeForgeBuilder]
// public readonly ref partial struct PeriodicRunnerBuilder<T>
// {
//     private readonly Fuse<IAsyncConsumator<Carrier<T>>> _left;
//     private readonly Action _handler;
//
//     internal PeriodicRunnerBuilder(Fuse<IAsyncConsumator<Carrier<T>>> left, Action handler)
//     {
//         _left = left;
//         _handler = handler;
//     }
//
//     /// <summary>
//     /// 
//     /// </summary>
//     /// <param name="period"></param>
//     /// <param name="timeProvider"></param>
//     /// <returns></returns>
//     /// <exception cref="ArgumentOutOfRangeException"></exception>
//     [ConstructFor]
//     Fuse<IAsyncConsumator<Carrier<T>>> InternalEvery(TimeSpan period, TimeProvider? timeProvider = null)
//     {
//         ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(period, TimeSpan.Zero);
//
//         return _left.Next(Executing.PeriodicRunnerProcessor<T>.Configure(_handler, period, timeProvider));
//     }
// }