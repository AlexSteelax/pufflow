using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using JetBrains.Annotations;
using Steelax.Pufflow.Abstractions;
using Steelax.Pufflow.Common;
using Steelax.Toolkit.HighPerformance.Concurrency.Collections;

namespace Steelax.Pufflow.Sdk.Test.Common;

/// <summary>
///     A test channel over a <see cref="Conduit{T}"/> exposing writer and reader handles as
///     <see cref="IAsyncProducator{T}"/> and <see cref="IAsyncConsumator{T}"/> views with optional
///     readiness notification.
/// </summary>
/// <param name="capacity">The maximum number of buffered elements.</param>
/// <typeparam name="T">The element type carried by the channel.</typeparam>
[PublicAPI]
public sealed class NotifiedChannel<T>(int capacity)
{
    private readonly Conduit<T> _buffer = new(capacity, ConduitBehavior.AwaitableReader | ConduitBehavior.AwaitableWriter);
    
    /// <summary>Returns a writer handle over the channel.</summary>
    /// <param name="canNotify">Whether the handle reports readiness via <see cref="IReadyNotifier"/>.</param>
    /// <returns>The writer handle.</returns>
    public ChannelWriter GetWriter(bool canNotify = true) => new(_buffer, canNotify);
    
    /// <summary>Returns a reader handle over the channel.</summary>
    /// <param name="canNotify">Whether the handle reports readiness via <see cref="IReadyNotifier"/>.</param>
    /// <returns>The reader handle.</returns>
    public ChannelReader GetReader(bool canNotify = true) => new(_buffer, canNotify);
    
    /// <summary>
    ///     The writer handle of a <see cref="NotifiedChannel{T}"/>: an <see cref="IAsyncProducator{T}"/> view.
    /// </summary>
    /// <param name="instance">The backing conduit.</param>
    /// <param name="canNotify">Whether the handle reports readiness via <see cref="IReadyNotifier"/>.</param>
    public sealed class ChannelWriter(Conduit<T> instance, bool canNotify) : IAsyncProducator<T>, IReadyNotifier
    {
        /// <summary>The number of elements currently buffered in the channel.</summary>
        public int Count => instance.Count;
        
        /// <summary>Wakes a reader waiting for new data.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void NotifyReaderReady() => instance.NotifyReaderReady();
        
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryWrite(T item) => instance.TryWrite(item);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryComplete(Exception? ex = null) => instance.TryComplete(ex);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask<bool> WaitToWriteAsync() => instance.WaitToWriteAsync();

        /// <inheritdoc/>
        public bool CanNotify => canNotify;
        
        /// <inheritdoc/>
        public IDisposable OnReady(Action action)
        {
            return ReadyNotifierToken
                .OnEvent(() => instance.OnWriteReady += action)
                .OnDispose(() => instance.OnWriteReady -= action)
                .Create(instance);
        }
    }

    /// <summary>
    ///     The reader handle of a <see cref="NotifiedChannel{T}"/>: an <see cref="IAsyncConsumator{T}"/> view.
    /// </summary>
    /// <param name="instance">The backing conduit.</param>
    /// <param name="canNotify">Whether the handle reports readiness via <see cref="IReadyNotifier"/>.</param>
    public sealed class ChannelReader(Conduit<T> instance, bool canNotify) : IAsyncConsumator<T>, IReadyNotifier
    {
        /// <summary>The number of elements currently buffered in the channel.</summary>
        public int Count => instance.Count;
        
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryRead([MaybeNullWhen(false)] out T item) => instance.TryRead(out item);
        
        /// <inheritdoc/>
        public bool IsCompleted
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get => instance.IsCompleted;
        }
        
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask<bool> WaitToReadAsync() => instance.WaitToReadAsync();
        
        /// <inheritdoc/>
        public bool CanNotify => canNotify;
        
        /// <inheritdoc/>
        public IDisposable OnReady(Action action)
        {
            if (!canNotify)
                throw new NotSupportedException();
            
            return ReadyNotifierToken
                .OnEvent(() => instance.OnReadReady += action)
                .OnDispose(() => instance.OnReadReady -= action)
                .Create(instance);
        }
    }
}