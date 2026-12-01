namespace Steelax.Pufflow.Tests;

public static partial class FlowContextTests
{
    public class DisposedSource
    {
        [Fact]
        public void Token_ShouldReturnCanceledToken()
        {
            var source = new FlowSource();
            var ctx = source.Context;
            source.Dispose();

            Assert.True(ctx.Token.IsCancellationRequested);
        }

        [Fact]
        public void Done_ShouldNotThrow()
        {
            var source = new FlowSource();
            var ctx = source.Context;
            source.Dispose();

            Assert.False(ctx.TryCancel(new OperationCanceledException()));
        }

        [Fact]
        public void ImplicitConversion_ShouldReturnCanceledToken()
        {
            var source = new FlowSource();
            var ctx = source.Context;
            source.Dispose();

            CancellationToken token = ctx;
            Assert.True(token.IsCancellationRequested);
        }
    }
}