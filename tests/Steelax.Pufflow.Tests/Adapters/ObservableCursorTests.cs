namespace Steelax.Pufflow.Tests.Adapters;

/// <summary>
///     Smoke tests for the <see cref="ObservableCursor{T}"/> composition (a <see cref="Cursor{T,TConsumator}"/>
///     over an <see cref="ObservableReader{T}"/>): both parts are covered by their own suites, so only the
///     wiring is exercised here.
/// </summary>
public static partial class ObservableCursorTests
{
    private static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}