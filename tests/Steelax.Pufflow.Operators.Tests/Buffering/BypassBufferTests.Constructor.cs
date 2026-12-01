namespace Steelax.Pufflow.Operators.Tests.Buffering;

public static partial class BypassBufferTests
{
    public sealed class Constructor
    {
        [Fact]
        public void ValidCapacity_DoesNotThrow()
        {
            // Configuration must produce a usable pipe without throwing (a value type, so the call itself
            // is the assertion).
            _ = Operators.Buffering.BypassBuffer<int>.Configure(4);
        }
    }
}