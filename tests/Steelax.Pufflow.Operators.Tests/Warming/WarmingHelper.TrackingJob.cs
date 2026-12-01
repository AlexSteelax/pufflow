using Steelax.Pufflow.Operators.Warming;

namespace Steelax.Pufflow.Operators.Tests.Warming;

internal static partial class WarmingHelper
{
    /// <summary>
    ///     A job that either completes synchronously (warm = "W" + key) or faults with the given exception,
    ///     and records whether it has been disposed.
    /// </summary>
    internal sealed class TrackingJob(Exception? fault = null) : IAsyncJob<int, string>
    {
        public bool Disposed { get; private set; }

        public Task ExecuteAsync(int[] keys, ResultHolder<int, string> holder, CancellationToken cancellationToken)
        {
            if (fault is not null)
                return Task.FromException(fault);

            foreach (var key in keys)
                holder.Write(key, $"W{key}");

            return Task.CompletedTask;
        }

        public void Dispose() => Disposed = true;
    }

    /// <summary>
    ///     A job whose completion is controlled by the test via a TCS (determinism), and which records
    ///     whether it has been disposed.
    /// </summary>
    internal sealed class TcsTrackingJob(TaskCompletionSource tcs) : IAsyncJob<int, string>
    {
        public bool Disposed { get; private set; }

        public async Task ExecuteAsync(int[] keys, ResultHolder<int, string> holder, CancellationToken cancellationToken)
        {
            await tcs.Task.WaitAsync(cancellationToken);
        }

        public void Dispose() => Disposed = true;
    }
}
