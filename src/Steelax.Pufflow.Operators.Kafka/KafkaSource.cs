using System.Runtime.CompilerServices;
using Confluent.Kafka;
using Steelax.Pufflow.Abstractions;
using Steelax.Pufflow.Adapters;
using Steelax.Pufflow.Common;
using Steelax.Pufflow.Progress;
using Steelax.Toolkit.HighPerformance.Concurrency.Primitives;
using static Steelax.Toolkit.HighPerformance.AdvanceBitOperations;

namespace Steelax.Pufflow.Operators.Kafka;

/// <summary>
///     Options for the <see cref="KafkaSource{TKey,TValue}" />: lifecycle cadence, the progress-window pool and
///     the idle/progress timing. The consumer passed to the source must be configured with
///     <c>EnableAutoOffsetStore = false</c> (see the source's remarks).
/// </summary>
public sealed record KafkaSourceOptions
{
    /// <summary>
    /// 
    /// </summary>
    /// <param name="lifeCycleIntervalMs"></param>
    public KafkaSourceOptions(int lifeCycleIntervalMs) : this(TimeSpan.FromMilliseconds(lifeCycleIntervalMs))
    {
    }

    /// <summary>
    ///     Initializes options with the specified lifecycle interval.
    /// </summary>
    public KafkaSourceOptions(TimeSpan lifeCycleInterval)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(lifeCycleInterval.TotalMilliseconds);
        LifeCycleInterval = lifeCycleInterval;
    }
    
    /// <summary>Gets the lifecycle interval.</summary>
    [PublicAPI]
    public TimeSpan LifeCycleInterval
    {
        get;
    }
    
    /// <summary>
    ///     The maximum number of concurrently open progress windows (the window pool size).
    /// </summary>
    [PublicAPI]
    public required int WindowSize
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(value, nameof(WindowSize));
            field = value;
        }
    }
    
    /// <summary>
    ///     The window lifetime: a window is closed once this time elapses from its opening.
    /// </summary>
    [PublicAPI]
    public required TimeSpan WindowLifetime
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(value, TimeSpan.Zero, nameof(WindowLifetime));
            field = value;
        }
    }
    
    /// <summary>
    ///     The capacity of the pending (emergency) deque: the maximum number of records buffered when the
    ///     output producer cannot accept them.
    /// </summary>
    [PublicAPI]
    public required int EmergencyCapacity
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(value, nameof(EmergencyCapacity));
            field = value;
        }
    }
    
    /// <summary>
    /// 
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException"></exception>
    [PublicAPI]
    public required TimeSpan ProgressInterval
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(value, TimeSpan.Zero, nameof(ProgressInterval));
            field = value;
        }
    }
    
    /// <summary>
    /// 
    /// </summary>
    [PublicAPI]
    public required TimeSpan IdleDueTime
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(value, TimeSpan.Zero, nameof(IdleDueTime));
            field = value;
        }
    }
}

/// <summary>
///     The Kafka consumer source: polls the <see cref="IConsumer{TKey,TValue}" /> with a non-blocking loop and
///     emits each record as a <see cref="Carrier{T}" />. Progress is tracked per partition in bounded windows
///     (<see cref="WatermarkOffsetTracker" />); once the reader of the stream confirms a watermark
///     (via <see cref="WatermarkTracker" />), the offsets of the confirmed windows are handed to the consumer
///     through <c>StoreOffset</c> and eventually committed by the consumer's auto-commit interval.
/// </summary>
/// <remarks>
///     <para>
///         The consumer must be configured with <c>EnableAutoOffsetStore = false</c>: the source stores offsets
///         explicitly via <see cref="IConsumer{TKey,TValue}.StoreOffset(Confluent.Kafka.TopicPartitionOffset)" />, and
///         librdkafka rejects that call with <c>RD_KAFKA_RESP_ERR__INVALID_ARG</c> while automatic offset storing
///         is enabled. Use <c>EnableAutoCommit = true</c> (with a suitable <c>AutoCommitIntervalMs</c>) to have the
///         stored offsets committed periodically, or drive commits externally.
///     </para>
///     <para>
///         The consumer is an infinite source with no natural end-of-stream: the loop runs until the flow is
///         canceled or an unrecoverable error is reported by the error policy. The consumer's lifetime is
///         external — the source does not dispose it.
///     </para>
/// </remarks>
[Flow]
internal sealed partial class KafkaSource<TKey, TValue> : IAsyncDisposable
{
    private readonly IConsumer<TKey, TValue> _consumer;
    private readonly WatermarkTracker _tracker;
    private readonly FanInSlim _signal;
    private readonly KafkaSourceOptions _options;
    private readonly Func<Exception, bool> _errorPolicy;

    private readonly WatchTimer<FanInSlim> _windowLifetimeTimer;
    private readonly WatchTimer<FanInSlim> _progressIntervalTimer;
    private readonly WatchTimer<FanInSlim> _idleDueTimeTimer;

    private ComputedWatermarkProvider _watermarkProvider;
    private WatermarkOffsetTracker _offsetTracker;
    private ObservableSpooler<Carrier<ConsumeResult<TKey,TValue>>,CarrierRingBuffer<ConsumeResult<TKey,TValue>>> _output;
    private uint _ready;
    private SwitchDecision _mode;
    private IdleState _idle;
    
    private const int OutputReady = 1;
    private const int WindowLifetimeSlot = 3;
    private const int ProgressIntervalSlot = 4;
    private const int IdleDueTimeSlot = 5;
    
    private KafkaSource(
        // переданные в конструктор disposable объекты - это ответственность внешнего кода в общем случае
        IConsumer<TKey, TValue> consumer,
        KafkaSourceOptions options,
        WatermarkTracker tracker,
        Func<Exception, bool> errorPolicy,
        WatermarkProvider? watermarkProvider,
        TimeProvider? timeProvider,
        IAsyncProducator<Carrier<ConsumeResult<TKey, TValue>>> output,
        FlowContext context)
    {
        ArgumentNullException.ThrowIfNull(consumer);

        _errorPolicy = errorPolicy;
        _options = options;
        _consumer = consumer;
        _tracker = tracker;
        _signal = new FanInSlim();

        _offsetTracker = new WatermarkOffsetTracker(options.WindowSize);
        _watermarkProvider = new ComputedWatermarkProvider(watermarkProvider);
        _output = Adapter.GetObservableSpooler(output, options.EmergencyCapacity);
        
        _windowLifetimeTimer = new WatchTimer<FanInSlim>(static state => state.Signal(WindowLifetimeSlot), _signal, timeProvider);
        _progressIntervalTimer = new WatchTimer<FanInSlim>(static state => state.Signal(ProgressIntervalSlot), _signal, options.ProgressInterval, timeProvider);
        _idleDueTimeTimer = new WatchTimer<FanInSlim>(static state => state.Signal(IdleDueTimeSlot), _signal, options.IdleDueTime, timeProvider);
        
        context.OnCancelled(_ => _signal.Complete());
        context.RegisterBackgroundProcess(static (context, @this) => @this.LoopAsync(context), this);
        
        SetBit(ref _ready, OutputReady);
    }

    private async Task LoopAsync(CancellationToken cancellationToken)
    {
        using var _ = _output.OnReady(_signal.GetSignalCallback(OutputReady).Handler);
        
        _progressIntervalTimer.Start();
        _idleDueTimeTimer.Start();
        
        while (!cancellationToken.IsCancellationRequested)
        {
            var newDecision = Flush();
            var next = false;
            
            // восстановление нормальной работ
            if (newDecision is SwitchDecision.Emergency or SwitchDecision.Default && _mode == SwitchDecision.Blocked)
                _consumer.Resume(_consumer.Assignment);
            
            _mode = newDecision;
            
            ConsumeResult<TKey,TValue>? result;

            // не останавливаемся
            try
            {
                result = _consumer.Consume(millisecondsTimeout: 0);
            }
            // исключение не выбрасываем
            // т.к. выбрасывание исключения запускает каскадную остановку пайплайна
            // вместо этого передаем ошибку следующему блоку, чтобы он мог корректно завершиться
            catch(Exception ex)
            {
                if (!_errorPolicy.Invoke(ex))
                {
                    if (!_output.TryComplete(ex))
                        Debug.Fail("");

                    return;
                }

                result = null;
            }

            if (result is not null)
            {
                _idle = IdleState.None;
                
                switch (_mode)
                {
                    // Ставим по одному TopicPartition на паузу - не самое оптимальное решение, но не усложняет код
                    case SwitchDecision.Blocked:
                        _consumer.Seek(result.TopicPartitionOffset);
                        _consumer.Pause([result.TopicPartition]);
                        break;
                    case SwitchDecision.Emergency:
                    case SwitchDecision.Default:
                        var watermark = _watermarkProvider.GetWatermark(out var advanced);
                        var tpe = TopicPartitionEpoch.FromResult(result);

                        ref var tracker = ref _offsetTracker.TakeWindow(out var newWindow);
                        
                        tracker.Add(watermark, tpe, result.Offset);

                        // Если прогресс не изменился, то упрощаем watermark для передачи по пайплайну
                        watermark = advanced ? watermark : default;
                        
                        // инвариант должен соблюдаться по контракту,
                        // т.к. перед началом цикла происходит безусловный Flush с перепроверкой условия
                        if (!_output.TryWrite(new Carrier<ConsumeResult<TKey, TValue>>(result, watermark)))
                            Debug.Fail("Данные должны были записаться");
                        
                        if (newWindow)
                            _windowLifetimeTimer.Start(_options.WindowLifetime);

                        next = true;
                        
                        break;
                }
            }
            else if (_idle == IdleState.None)
            {
                _idle = IdleState.Waiting;
            }
            
            if (TryUnsetBit(ref _ready, WindowLifetimeSlot) && _offsetTracker.NextWindow())
                _windowLifetimeTimer.Start(_options.WindowLifetime);

            if (TryUnsetBit(ref _ready, ProgressIntervalSlot))
            {
                var progress = _tracker.GetProgress();
                
                try
                {
                    _offsetTracker.WriteTo(progress, _consumer);
                }
                catch (Exception ex)
                {
                    if (!_errorPolicy.Invoke(ex))
                    {
                        if (!_output.TryComplete(ex))
                            Debug.Fail("");

                        return;
                    }
                }
                
                // т.к. окна были извлечены, то перевзводим таймер, т.к. он мог остановится из-за переполнения слотов
                _windowLifetimeTimer.Start(_options.WindowLifetime);
            }

            // нет необходимости слать периодические idle маркеры.
            // idle маркер нужен только после долгого периода тишины,
            // чтобы продвинуть прогресс и исключить зависание в неопределенной ситуатции следующих блоков.
            if (TryUnsetBit(ref _ready, IdleDueTimeSlot) && _idle == IdleState.Waiting)
            {
                // гарантированно следующая watermark
                var watermark = _watermarkProvider.GetWatermark(true);
        
                // Spooler содержит механизм схлопывания, запись только watermark должна быть всегда успешной
                if (!_output.TryWrite(new Carrier<ConsumeResult<TKey, TValue>>(watermark)))
                    Debug.Fail("");
                    
                _idle = IdleState.Wrote;
            }
            
            if (_signal.Take() is var ready && HasAnyBits(ready) || next)
            {
                _ready |= ready;
                continue;
            }

            await _signal.WaitToReadyAsync();
        }
        
        // выход из цикла возможен только по токену отмены или политике обработки ошибок;
        // в случае срабатвания политики exception уже будет проставлен и операция вернет безвредный true;
        // иначе установит OperationCanceledException, чтоб мягко погасить остальне блоки пайплайна;
        // consumer - это бесконечный источник данных, выход без ошибки из петли невозможен;
        // ранее KafkaErrorAction использовался, чтоб можно было выйти из цикла обработки без ошибки,
        // но в реальности тест источника должны бть только в данной библиотеке,
        // а конечный пользователь должен будет использовать тестовое SDK и организовывать пайплайн так,
        // чтобы можно было заменить KafkaSource источником из SDK,
        // если для тестирования действительно есть потребность в тестировании всего пайплайна
        if (!_output.TryComplete(new OperationCanceledException(cancellationToken)))
            Debug.Fail("");
    }

    public async ValueTask DisposeAsync()
    {
        await _windowLifetimeTimer.DisposeAsync();
        await _progressIntervalTimer.DisposeAsync();
        await _idleDueTimeTimer.DisposeAsync();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private SwitchDecision Flush()
    {
        if (IsBitSet(_ready, OutputReady))
            _output.Flush();

        if (!_output.HasCapacity)
        {
            UnsetBit(ref _ready, OutputReady);
            return SwitchDecision.Blocked;
        }
        
        // ReSharper disable once InvertIf
        if (_output.Count > 0)
        {
            UnsetBit(ref _ready, OutputReady);
            return SwitchDecision.Emergency;
        }
        
        return SwitchDecision.Default;
    }

    private enum SwitchDecision
    {
        // Буфер пуст, поток обработки справляется, работаем в штатном режиме
        Default = 0,
        
        // Выходной буфер содержит элементы, необходимо перейти в замедленный режим
        Emergency,
        
        // Выходной буфер заполнился, необходимо перейти на паузу
        Blocked
    }

    private enum IdleState
    {
        None = 0,
        Waiting,
        Wrote
    }
}