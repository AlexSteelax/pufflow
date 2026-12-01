using JetBrains.Annotations;
using Xunit;

namespace Steelax.Pufflow.Operators.Kafka.Tests;

[PublicAPI]
public static class TestCollections
{
    public const string Sequential = "Sequential";
    
    [CollectionDefinition(Sequential, DisableParallelization = true)]
    public class SequentialCollectionDefinition;
}