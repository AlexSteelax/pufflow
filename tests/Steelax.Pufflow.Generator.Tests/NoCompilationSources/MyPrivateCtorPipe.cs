using Steelax.Pufflow;
using Steelax.Pufflow.Abstractions;

namespace Steelax.Pufflow.Generator.Tests.NoCompilationSources;

[Flow]
internal sealed partial class MyPrivateCtorPipe<T1, T2>
{
    private MyPrivateCtorPipe(IConsumator<T1> reader, out IConsumator<T2> output, FlowContext _)
    {
        _ = reader;
        output = null!;
    }
}