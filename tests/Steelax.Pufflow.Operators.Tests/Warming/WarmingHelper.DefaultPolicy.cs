using JetBrains.Annotations;
using Steelax.Pufflow.Operators.Warming;

namespace Steelax.Pufflow.Operators.Tests.Warming;

internal static partial class WarmingHelper
{
    /// <summary>A policy that warms every key exactly once (warm-once via the <see cref="IWarmPolicy{TKey}.OnWarm" /> signal).</summary>
    [PublicAPI]
    public sealed class DefaultPolicy : IWarmPolicy<int>
    {
        private readonly HashSet<int> _warmed = [];

        public bool ShouldWarm(scoped in int key) => !_warmed.Contains(key);

        public void OnWarm(scoped in int key) => _warmed.Add(key);
    }
}