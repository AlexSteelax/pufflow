using Steelax.TypeForge;

namespace Steelax.Pufflow.Common;

/// <summary>
///     A readiness subscription token: binds the subscription (event) and disposal (unsubscribe) actions
///     together and registers the callback under the given synchronization context. Disposing the token
///     detaches the callback.
/// </summary>
[TypeForgeBuilder(true)]
public sealed partial class ReadyNotifierToken(object syncRoot, Action unsubscriber) : IDisposable
{
    private bool _disposed;
    
    [ConstructFor]
    [StepWith(0, "OnEvent")]
    [StepWith(1, "OnDispose")]
    private static ReadyNotifierToken Create(
        [StepFor(0)] Action subscriber,
        [StepFor(1)] Action unsubscriber,
        object syncRoot)
    {
        lock (syncRoot)
        {
            subscriber.Invoke();
        }

        return new ReadyNotifierToken(syncRoot, unsubscriber);
    }
    
    /// <inheritdoc/>
    public void Dispose()
    {
        if (_disposed)
            return;
        
        _disposed = true;

        lock (syncRoot)
        {
            unsubscriber.Invoke();
        }
    }
}
