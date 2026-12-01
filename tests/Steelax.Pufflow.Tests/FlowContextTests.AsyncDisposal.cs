namespace Steelax.Pufflow.Tests;

public static partial class FlowContextTests
{
    public class AsyncDisposal
    {
        [Fact]
        public async Task DisposeAsync_ShouldCancelContext()
        {
            var source = new FlowSource();
            var ctx = source.Context;

            await source.DisposeAsync();
            // Source is disposed; ctx still holds reference to the CTS

            Assert.True(ctx.Token.IsCancellationRequested);
        }

        [Fact]
        public async Task Done_AfterDisposeAsync_ShouldNotThrow()
        {
            var source = new FlowSource();
            var ctx = source.Context;

            await source.DisposeAsync();
            // Source disposed, ctx should still be safe

            Assert.False(ctx.TryCancel(new OperationCanceledException()));
        }
    }
}