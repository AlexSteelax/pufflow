namespace Steelax.Pufflow.Operators.Builders;

/// <summary>
///     Fluent builder of the map operator. Started by <c>Map()</c> on a consumator or producator fuse
///     and finished by the generated <c>To(...)</c> chain.
/// </summary>
public static partial class MapBuilder
{
    private enum Steps
    {
        To
    }
}