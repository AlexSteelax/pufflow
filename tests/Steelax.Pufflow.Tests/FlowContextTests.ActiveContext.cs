namespace Steelax.Pufflow.Tests;

public static partial class FlowContextTests
{
    public class ActiveContext
    {
        [Fact]
        public void Token_ShouldReturnActiveToken()
        {
            using var source = new FlowSource();
            var ctx = source.Context;

            Assert.False(ctx.Token.IsCancellationRequested);
        }

        [Fact]
        public void Done_ShouldCancelToken()
        {
            using var source = new FlowSource();
            var ctx = source.Context;

            Assert.True(ctx.TryCancel(new OperationCanceledException()));

            Assert.True(ctx.Token.IsCancellationRequested);
        }

        [Fact]
        public void Done_MultipleCalls_ShouldNotThrow()
        {
            using var source = new FlowSource();
            var ctx = source.Context;

            Assert.True(ctx.TryCancel(new OperationCanceledException()));
            Assert.False(ctx.TryCancel(new OperationCanceledException()));
            Assert.False(ctx.TryCancel(new OperationCanceledException()));

            Assert.True(ctx.Token.IsCancellationRequested);
        }

        [Fact]
        public void ImplicitConversion_ShouldReturnActiveToken()
        {
            using var source = new FlowSource();
            var ctx = source.Context;

            CancellationToken token = ctx;
            Assert.False(token.IsCancellationRequested);

            ctx.TryCancel(new OperationCanceledException());
            Assert.True(token.IsCancellationRequested);
        }
    }
}