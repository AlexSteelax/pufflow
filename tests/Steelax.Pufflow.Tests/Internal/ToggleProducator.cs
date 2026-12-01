namespace Steelax.Pufflow.Tests.Internal;

/// <summary>
///     A synchronous push target double for spool tests: accepts or rejects writes (via <see cref="Accepting"/>),
///     records the accepted sequence and the completion exception, and tracks completion.
/// </summary>
internal sealed class ToggleProducator<T> : IProducator<T>
{
    private readonly List<T> _written = [];

    public bool Accepting { get; set; } = true;

    /// <summary>Limits the number of accepted writes; <see langword="null"/> accepts any number.</summary>
    public int? MaxWrites { get; set; }

    /// <summary>When set, <see cref="TryWrite"/> throws this exception instead of recording the value.</summary>
    public Exception? ThrowOnWrite { get; set; }

    public Exception? Completion { get; private set; }

    public IReadOnlyList<T> Written => _written;

    public bool IsCompleted { get; private set; }

    public bool TryWrite(T item)
    {
        if (ThrowOnWrite is { } ex)
            throw ex;

        if (IsCompleted || !Accepting || (MaxWrites is { } max && _written.Count >= max))
            return false;

        _written.Add(item);
        return true;
    }

    public bool TryComplete(Exception? ex = null)
    {
        if (IsCompleted)
            return false;

        IsCompleted = true;
        Completion = ex;
        return true;
    }
}
