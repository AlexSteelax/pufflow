namespace Steelax.Pufflow.Abstractions;

/// <summary>
///     An edge-triggered readiness signal: notifies a subscriber when the observed stream surface becomes
///     ready — data or capacity became available — or reaches a terminal state.
/// </summary>
public interface IReadyNotifier
{
    /// <summary>
    ///     Indicates whether this surface can actually raise readiness callbacks. <see langword="true"/> by
    ///     default; a wrapper that implements <see cref="IReadyNotifier"/> over a surface that cannot notify
    ///     overrides this to report its real capability, so a consumer can fall back to a wait-based bridge.
    /// </summary>
    bool CanNotify => true;

    /// <summary>
    ///     Subscribes a readiness callback. The callback fires each time the observed surface signals
    ///     readiness (or completion).
    /// </summary>
    /// <param name="action">The callback invoked when the surface becomes ready.</param>
    /// <returns>
    ///     A token that detaches the callback when disposed. Disposing the token removes the subscription;
    ///     the token must be disposed to avoid a dangling callback.
    /// </returns>
    IDisposable OnReady(Action action);
}