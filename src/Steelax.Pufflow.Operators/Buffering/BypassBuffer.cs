using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using Steelax.Pufflow.Common;
using Steelax.Toolkit.HighPerformance.Concurrency.Collections;

namespace Steelax.Pufflow.Operators.Buffering;

/// <summary>Async(sync) push → async pull passive buffer bridge.</summary>
[Flow]
internal sealed partial class BypassBuffer<T>
{
    // ReSharper disable once PrivateFieldCanBeConvertedToLocalVariable
    private readonly Conduit<T> _buffer;

    private BypassBuffer(int capacity, out IAsyncProducator<T> producer, out IAsyncConsumator<T> target, FlowContext context)
    {
        _buffer = new Conduit<T>(capacity, ConduitBehavior.AwaitableReader | ConduitBehavior.AwaitableWriter);
        
        var writer = new ConduitWriter(_buffer);
        var reader = new ConduitReader(_buffer);
        
        producer = writer;
        target = reader;

        context.OnCancelled(token => _buffer.TryComplete(new OperationCanceledException(token)));
    }

    private sealed class ConduitWriter(Conduit<T> instance) : IAsyncProducator<T>, IReadyNotifier
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryWrite(T item) => instance.TryWrite(item);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryComplete(Exception? ex = null) => instance.TryComplete(ex);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask<bool> WaitToWriteAsync() => instance.WaitToWriteAsync();

        public IDisposable OnReady(Action action)
        {
            return ReadyNotifierToken
                .OnEvent(() => instance.OnWriteReady += action)
                .OnDispose(() => instance.OnWriteReady -= action)
                .Create(instance);
        }
    }

    private sealed class ConduitReader(Conduit<T> instance) : IAsyncConsumator<T>, IReadyNotifier
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryRead([MaybeNullWhen(false)] out T item) => instance.TryRead(out item);
        
        public bool IsCompleted
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get => instance.IsCompleted;
        }
        
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask<bool> WaitToReadAsync() => instance.WaitToReadAsync();

        public IDisposable OnReady(Action action)
        {
            return ReadyNotifierToken
                .OnEvent(() => instance.OnReadReady += action)
                .OnDispose(() => instance.OnReadReady -= action)
                .Create(instance);
        }
    }
}