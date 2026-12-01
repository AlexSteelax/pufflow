namespace Steelax.Pufflow.Tests.Adapters;

/// <summary>
///     Tests for the <see cref="ObservableReader{T}"/> adapter: a ready-notifying consumator
///     (<see cref="IReadyNotifier"/> with <c>CanNotify=true</c>) is signalled through its own readiness, while any
///     other consumator is bridged through the internal <c>WaitToReadAsync</c> signal armed by a failed read.
/// </summary>
public static partial class ObservableReaderTests
{
    private static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}