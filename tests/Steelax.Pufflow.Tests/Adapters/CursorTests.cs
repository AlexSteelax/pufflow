using Steelax.Pufflow.Sdk.Test.Common;

namespace Steelax.Pufflow.Tests.Adapters;

/// <summary>
///     Tests for the peek/ack cursor adapters: <see cref="Pufflow.Adapters.Cursor{T}"/> holds the current value until it is
///     acknowledged (<see cref="Cursor{T,TConsumator}.Ack"/>), and <see cref="Cursor{T,TConsumator}"/> composes
///     a concrete consumator type. Sources are driven by the <see cref="NotifiedChannel{T}"/>.
/// </summary>
public static partial class CursorTests;