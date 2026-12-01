using Steelax.Pufflow;
using Steelax.Pufflow.Abstractions;

namespace Steelax.Pufflow.Generator.Tests.NoCompilationSources;

[Flow]
internal partial class MySourceConfigurableAsyncConsumator<T>
{
    private MySourceConfigurableAsyncConsumator([Configurable] IAsyncConsumator<T> consumator, out IAsyncConsumator<T> output)
    {
        _ = consumator;
        output = null!;
    }
}
