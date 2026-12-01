using JetBrains.Annotations;
using Steelax.Pufflow.Operators.Warming;

namespace Steelax.Pufflow.Operators.Tests.Warming;

internal static partial class WarmingHelper
{
    /// <summary>A policy that warms keys matching the supplied predicate; does not remember warmed keys.</summary>
    [PublicAPI]
    public sealed class PredicatePolicy(Func<int, bool> predicate) : IWarmPolicy<int>
    {
        public bool ShouldWarm(scoped in int key) => predicate.Invoke(key);

        public void OnWarm(scoped in int key)
        {
        }
    }
}