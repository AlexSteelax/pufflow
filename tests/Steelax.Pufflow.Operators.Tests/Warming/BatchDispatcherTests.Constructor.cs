using Steelax.Pufflow.Operators.Warming;

namespace Steelax.Pufflow.Operators.Tests.Warming;

/// <summary>Tests for the <see cref="BatchDispatcher{TKey,TWarm,THasher}" /> constructor validation.</summary>
public static partial class BatchDispatcherTests
{
    public sealed class Constructor
    {
        [Theory]
        [InlineData(0)]
        [InlineData(-1)]
        public void InvalidBatchCapacity_ThrowsArgumentOutOfRangeException(int batchCapacity)
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => Create(batchCapacity: batchCapacity));
        }

        [Theory]
        [InlineData(0)]
        [InlineData(-1)]
        public void InvalidMaxConcurrency_ThrowsArgumentOutOfRangeException(int maxConcurrency)
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => Create(maxConcurrency: maxConcurrency));
        }

        [Theory]
        [InlineData(0)]
        [InlineData(-1)]
        public void InvalidMaxQueued_ThrowsArgumentOutOfRangeException(int maxQueued)
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => Create(maxQueued: maxQueued));
        }

        [Theory]
        [InlineData(-0.1f)]
        [InlineData(1.1f)]
        public void InvalidMaxPooledJobsRatio_ThrowsArgumentOutOfRangeException(float maxPooledJobsRatio)
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => Create(maxPooledJobsRatio: maxPooledJobsRatio));
        }

        [Fact]
        public async Task ValidArguments_DoesNotThrow()
        {
            await using var dispatcher = Create();
            Assert.NotNull(dispatcher);
        }
    }
}
