using Steelax.Pufflow.Abstractions;
using Steelax.TypeForge;

namespace Steelax.Pufflow.Sdk.Test.Builders;

/// <summary>
/// 
/// </summary>
/// <param name="flowSource"></param>
/// <param name="general"></param>
/// <typeparam name="T"></typeparam>
[TypeForgeBuilder]
public readonly ref partial struct SourceFlowBuilder<T>(FlowSource flowSource, IAsyncEnumerable<T> general)
{
    [ConstructFor] private Fuse<IAsyncConsumator<T>> InternalEmitAsyncConsumator(bool notify = true) => flowSource.On(TestFlowSource<T>.AsyncConsumator.Configure(general, notify));
    [ConstructFor] private Fuse<IConsumator<T>> InternalEmitConsumator(bool notify = true) => flowSource.On(TestFlowSource<T>.Consumator.Configure(general, notify));
    
    [ConstructFor] private Fuse<IAsyncProducator<T>> InternalEmitAsyncProducator() => flowSource.On(TestFlowSource<T>.AsyncProducator.Configure(general));
    [ConstructFor] private Fuse<IProducator<T>> InternalEmitProducator() => flowSource.On(TestFlowSource<T>.Producator.Configure(general));
    
    [ConstructFor] private Fuse<IAsyncEnumerator<T>> InternalEmitAsyncEnumerator() => flowSource.On(TestFlowSource<T>.AsyncEnumerator.Configure(general));
}