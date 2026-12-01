namespace Steelax.Pufflow.Tests.Adapters;

/// <summary>
///     Smoke tests for the <see cref="ObservableSpooler{T, TBuffer}"/> composition (a
///     <see cref="Spooler{T, TProducator, TBuffer}"/> over a ready-notifying producator): both parts are covered by
///     their own suites, so only the wiring is exercised here.
/// </summary>
public static partial class ObservableSpoolerTests
{
    private static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}