namespace Steelax.Pufflow.Operators.Warming;

/// <summary>
///     Decides whether a key requires warming before its values are forwarded downstream.
/// </summary>
/// <typeparam name="TKey">The key type used to partition the stream for warming.</typeparam>
/// <remarks>
///     <para>
///         <see cref="ShouldWarm"/> is a pure decision predicate. The warm <em>result</em> is not delivered to
///         the policy — it flows downstream as a <see cref="WarmOutput{TKey,TValue,TGroup,TWarm}" /> item, so the
///         block that consumes the warmed value reacts to it.
///     </para>
///     <para>
///         <see cref="OnWarm"/> is an identity-only lifecycle notification: it fires when a key's warming has
///         completed (with no warm data payload), letting the policy remember which keys have been warmed — e.g.
///         to implement warm-once, a cooldown or a TTL before re-warming. Both members are invoked on the
///         processor's consumer-loop thread, so a policy that uses only these two may keep its state without
///         synchronization; the caller must treat duplicate <see cref="OnWarm"/> notifications for the same key
///         as idempotent.
///     </para>
/// </remarks>
[PublicAPI]
public interface IWarmPolicy<TKey>
{
    /// <summary>
    ///     Determines whether the specified <paramref name="key"/> requires warming before its values are
    ///     forwarded downstream.
    /// </summary>
    /// <param name="key">The key to check.</param>
    /// <returns><see langword="true"/> if the key requires warming; otherwise, <see langword="false"/>.</returns>
    [PublicAPI]
    bool ShouldWarm(scoped in TKey key);

    /// <summary>
    ///     Notifies that the warming of <paramref name="key"/> has completed. The warm data itself is not
    ///     passed — it flows downstream — so the policy only learns <em>which</em> key was warmed.
    /// </summary>
    /// <param name="key">The key whose warming completed.</param>
    [PublicAPI]
    void OnWarm(scoped in TKey key);
}