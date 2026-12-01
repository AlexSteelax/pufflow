namespace Steelax.Pufflow.Operators.Tests.Warming;

/// <summary>
///     Unit tests for the <see cref="Steelax.Pufflow.Operators.Warming.JobDescriptor{TKey,TWarm,THasher}" /> class:
///     key buffering/sealing, the job lifecycle, the resumable result enumerator and the fault/disposal
///     contract. The concrete test cases live in grouped partial files (<c>State</c>, <c>Append</c>,
///     <c>RunJob</c>, <c>Enumeration</c>, <c>Faults</c>, <c>Lifecycle</c>); shared test doubles come from
///     <see cref="WarmingHelper" />.
/// </summary>
public static partial class JobDescriptorTests;
