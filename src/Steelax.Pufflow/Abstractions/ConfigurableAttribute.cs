namespace Steelax.Pufflow.Abstractions;

/// <summary>
///     Marks a constructor parameter of a <see cref="FlowAttribute" /> component as a plain configuration value.
/// </summary>
/// <remarks>
///     When a parameter is annotated with this attribute, the <c>GetFlowGenerator</c> source generator
///     excludes it from flow classification: even a flow-like interface (<c>IConsumator</c>/<c>IAsyncConsumator</c>
///     and friends) is treated as a regular parameter of the emitted <c>Configure(...)</c> factory instead of
///     being wired into the flow graph.
/// </remarks>
[AttributeUsage(AttributeTargets.Parameter)]
public class ConfigurableAttribute : Attribute;