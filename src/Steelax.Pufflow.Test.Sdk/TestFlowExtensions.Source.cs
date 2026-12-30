using JetBrains.Annotations;
using Steelax.Pufflow.Sdk.Test.Builders;

namespace Steelax.Pufflow.Sdk.Test;

public static partial class TestFlowExtensions
{
    extension(FlowSource flowSource)
    {
        /// <summary>
        ///     Starts a flow from an async enumerable source; finish the builder with one of the <c>Emit*</c>
        ///     terminals.
        /// </summary>
        /// <param name="general">The data to feed into the flow.</param>
        /// <typeparam name="T">The element type of the source.</typeparam>
        /// <returns>A chain entry point for the source stage.</returns>
        [PublicAPI]
        public SourceFlowBuilder<T> On<T>(IAsyncEnumerable<T> general)
        {
            return new SourceFlowBuilder<T>(flowSource, general);
        }

        /// <summary>
        ///     Starts a flow from an enumerable source (buffered into an async sequence); finish the builder
        ///     with one of the <c>Emit*</c> terminals.
        /// </summary>
        /// <param name="general">The data to feed into the flow.</param>
        /// <typeparam name="T">The element type of the source.</typeparam>
        /// <returns>A chain entry point for the source stage.</returns>
        [PublicAPI]
        public SourceFlowBuilder<T> On<T>(IEnumerable<T> general)
        {
            return new SourceFlowBuilder<T>(flowSource, general.ToAsyncEnumerable());
        }
    }
}