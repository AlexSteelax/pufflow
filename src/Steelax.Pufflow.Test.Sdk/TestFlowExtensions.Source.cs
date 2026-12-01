using JetBrains.Annotations;
using Steelax.Pufflow.Sdk.Test.Builders;

namespace Steelax.Pufflow.Sdk.Test;

public static partial class TestFlowExtensions
{
    extension(FlowSource flowSource)
    {
        /// <summary>
        /// 
        /// </summary>
        /// <param name="general"></param>
        /// <typeparam name="T"></typeparam>
        /// <returns></returns>
        [PublicAPI]
        public SourceFlowBuilder<T> On<T>(IAsyncEnumerable<T> general)
        {
            return new SourceFlowBuilder<T>(flowSource, general);
        }

        /// <summary>
        /// 
        /// </summary>
        /// <param name="general"></param>
        /// <typeparam name="T"></typeparam>
        /// <returns></returns>
        [PublicAPI]
        public SourceFlowBuilder<T> On<T>(IEnumerable<T> general)
        {
            return new SourceFlowBuilder<T>(flowSource, general.ToAsyncEnumerable());
        }
    }
}