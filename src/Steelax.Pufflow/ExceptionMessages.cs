namespace Steelax.Pufflow;

internal static class ExceptionMessages
{
    public const string CompleteNotSupported =
        "The operation does not support completing the sequence.";

    public const string CompleteNotSupportedFaultPath =
        CompleteNotSupported + " The target is already terminated on the fault path.";

    public const string CompleteNotSupportedFlushError =
        CompleteNotSupported + " The target refused to complete with the flush error.";
}