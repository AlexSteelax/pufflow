using Steelax.Pufflow.Abstractions;
using static Steelax.Pufflow.Generator.Tests.TestMarshal;

namespace Steelax.Pufflow.Generator.Tests;

public class EdgeCasesTests
{
    [Fact]
    public void WithoutDataflowAttribute_DoesNotGenerate()
    {
        var runResult = RunGenerator(GetNoCompilationSource("NoAttribute"));

        Assert.DoesNotContain(runResult.GeneratedTrees, t => IsGeneratedFor(t.FilePath, "NoAttribute"));
    }

    [Fact]
    public void NoFlowConstructor_DoesNotGenerate()
    {
        var runResult = RunGenerator(GetNoCompilationSource("NoFlowConstructor"));

        Assert.DoesNotContain(runResult.GeneratedTrees, t => IsGeneratedFor(t.FilePath, "NoFlowConstructor"));
    }

    [Fact]
    public void GenericClassWithConstraints_DoesNotEmitConstraintsInGeneratedCode()
    {
        var source = GetNoCompilationSource("MyConstrained");
        var runResult = RunGenerator(source);
        var tree = FindGenerated(runResult, "MyConstrained");

        Assert.NotNull(tree);

        var text = tree.GetText(TestContext.Current.CancellationToken).ToString();

        // Constraints are declared on the user-authored partial, never on the emitted generic args.
        Assert.DoesNotMatch(@"partial class MyConstrained<T, TBatch>\s+where", text);

        // The Configure factory is still produced (a pipe over async consumators).
        Assert.Matches(ConfigureMarkerPattern(typeof(Pipe<,>), typeof(IAsyncConsumator<>), typeof(IAsyncConsumator<>)), text);
    }

    [Theory]
    [InlineData("MySourceConfigurableConsumator", "IConsumator<T>")]
    [InlineData("MySourceConfigurableAsyncConsumator", "IAsyncConsumator<T>")]
    public void ConfigurableFlowLikeArg_IsPassedThroughConfigure(string name, string iface)
    {
        var source = GetNoCompilationSource(name);
        var runResult = RunGenerator(source);
        var tree = FindGenerated(runResult, name);

        Assert.NotNull(tree);

        var text = tree.GetText(TestContext.Current.CancellationToken).ToString();

        // The [Configurable] flow-like argument is a plain Configure parameter, not a flow link.
        Assert.Contains("Configure(Steelax.Pufflow.Abstractions." + iface + " consumator)", text);

        // The configurable argument is forwarded verbatim into the constructor call.
        Assert.Contains("new " + name + "<T>(consumator, out __output)", text);

        // FlowContext is optional: it is omitted from the generated code when absent from the ctor.
        Assert.DoesNotContain("FlowContext", text);
    }

    [Fact]
    public void GeneratedFileNames_AreQualifiedAndCollisionFree()
    {
        var runResult = RunGenerator(
            GetNoCompilationSource("MySourceConsumator") + "\n" +
            GetNoCompilationSource("OtherNamespace.MySourceConsumator"));

        // Both classes share the simple name, so both must be emitted with distinct qualified names.
        var trees = runResult.GeneratedTrees.Where(t => IsGeneratedFor(t.FilePath, "MySourceConsumator")).ToList();

        Assert.Equal(2, trees.Count);
        Assert.Equal(2, trees.Select(t => t.FilePath).Distinct().Count());

        // No generator failure from duplicate hint names.
        Assert.DoesNotContain(runResult.Diagnostics, d => d.Id == "CS8785");

        // The hint name embeds the collapsed namespace and the containing type's generic arity.
        Assert.Contains(trees, t => t.FilePath.EndsWith("Pufflow.Generator.Tests.NoCompilationSources.MySourceConsumator-1.g.cs"));
        Assert.Contains(trees, t => t.FilePath.EndsWith("Pufflow.Generator.Tests.OtherNamespace.MySourceConsumator-1.g.cs"));
    }
}