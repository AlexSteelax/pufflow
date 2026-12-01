namespace Steelax.Pufflow.Tests;

public static partial class FlowContextTests
{
    public class DefaultContext
    {
        private readonly FlowContext _context = default;

        [Fact]
        public void Token_ShouldReturnNone()
        {
            Assert.Equal(CancellationToken.None, _context.Token);
        }

        [Fact]
        public void Done_ShouldNotThrow()
        {
            Assert.False(_context.TryCancel(new OperationCanceledException()));
        }

        [Fact]
        public void ImplicitConversion_ShouldReturnNone()
        {
            CancellationToken token = _context;
            Assert.Equal(CancellationToken.None, token);
        }
    }
}