namespace Steelax.Pufflow.Tests;

public static partial class FlowContextTests
{
    public class ThreadSafety
    {
        [Fact]
        public void ConcurrentDone_ShouldNotThrow()
        {
            using var source = new FlowSource();
            var ctx = source.Context;

            var actions = Enumerable
                .Range(0, 10)
                .Select(_ => (Action)(() => ctx.TryCancel(new OperationCanceledException())))
                .ToArray();

            Assert.Multiple(actions);
        }

        [Fact]
        public void ConcurrentTokenRead_ShouldNotThrow()
        {
            using var source = new FlowSource();
            var ctx = source.Context;

            static void ReadToken(FlowContext c)
            {
                _ = c.Token;
            }

            var actions = new Action[10];

            for (var i = 0; i < actions.Length; i++)
                actions[i] = () => ReadToken(ctx);

            Assert.Multiple(actions);
        }
    }
}