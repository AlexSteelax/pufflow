using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using JetBrains.Annotations;
using Steelax.Pufflow.Abstractions;
using Steelax.Pufflow.Common;
using Steelax.Toolkit.HighPerformance.Concurrency.Collections;

namespace Steelax.Pufflow.Sdk.Test.Common;

/// <summary>
/// 
/// </summary>
/// <param name="capacity"></param>
/// <typeparam name="T"></typeparam>
[PublicAPI]
public sealed class NotifiedChannel<T>(int capacity)
{
    private readonly Conduit<T> _buffer = new(capacity, ConduitBehavior.AwaitableReader | ConduitBehavior.AwaitableWriter);
    
    /// <summary>
    /// 
    /// </summary>
    /// <param name="canNotify"></param>
    /// <returns></returns>
    public ChannelWriter GetWriter(bool canNotify = true) => new(_buffer, canNotify);
    
    /// <summary>
    /// 
    /// </summary>
    /// <param name="canNotify"></param>
    /// <returns></returns>
    public ChannelReader GetReader(bool canNotify = true) => new(_buffer, canNotify);
    
    /// <summary>
    /// 
    /// </summary>
    /// <param name="instance"></param>
    /// <param name="canNotify"></param>
    public sealed class ChannelWriter(Conduit<T> instance, bool canNotify) : IAsyncProducator<T>, IReadyNotifier
    {
        /// <summary>
        /// 
        /// </summary>
        public int Count => instance.Count;
        
        /// <summary>
        /// 
        /// </summary>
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
    /// 
    /// </summary>
    /// <param name="instance"></param>
    /// <param name="canNotify"></param>
    public sealed class ChannelReader(Conduit<T> instance, bool canNotify) : IAsyncConsumator<T>, IReadyNotifier
    {
        /// <summary>
        /// 
        /// </summary>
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