using Steelax.Pufflow;
using Steelax.Pufflow.Abstractions;

namespace Steelax.Pufflow.Generator.Tests.NoCompilationSources;

[Flow]
internal partial class MySourceConfigurableConsumator<T>
{
    private MySourceConfigurableConsumator([Configurable] IConsumator<T> consumator, out IConsumator<T> output)
    {
        _ = consumator;
        output = null!;
    }
}
