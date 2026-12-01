namespace Steelax.Pufflow.Tests.Adapters;

/// <summary>
///     Tests for the <see cref="ObservableWriter{T}"/> adapter: a ready-notifying producator
///     (<see cref="IReadyNotifier"/> with <c>CanNotify=true</c>) is signalled through its own readiness, while any
///     other producator is bridged through the internal <c>WaitToWriteAsync</c> signal armed by a rejected write.
/// </summary>
public static partial class ObservableWriterTests
{
    private static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}