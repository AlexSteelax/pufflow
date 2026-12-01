# Testing flow pipelines: primitives and approaches

> A guide for writing tests with `Steelax.Pufflow.Test.Sdk` + `Steelax.Pufflow.Xunit.Assert`.
> Primitives: `CarrierSeq`, `ManualSeq`, `NotifiedChannel`, `ReadOnlyQueue`, `Throttle`, `ToFlat`,
> `OnlyPassthrough(AndAccumulated)`, `Watermark`, `Assert.CarrierEqual` / `Assert.WaitUntil` / `Assert.OrderIncreasing`.
> Sections 15–19: the `Watermark` model, Kafka unit tests, broker integration tests, benchmarking with the SDK,
> and infinite-source collection/shutdown. Section 20: `MergeSources` multi-source testing.
> Section 21: the Warming operator — the `For/Of/Use/Prefetch` builder, the `WarmOutputState` union and the
> order semantics of its output.

## 1. Running a `FlowSource` and waiting

### Basic pattern

```csharp
await using var flow = new FlowSource();   // Dispose is guaranteed

flow
    .On(input)                       // IEnumerable<T> or IAsyncEnumerable<T>
    .EmitAsyncConsumator()           // one of the five surfaces (see §10)
    .Sink(out var queue);            // ReadOnlyQueue<T>

await flow.ExecuteAsync(TestContext.Current.CancellationToken);
var output = queue.TakeAll(TestContext.Current.CancellationToken);   // full drain
```

- `await using` is mandatory: `FlowSource.Dispose` stops the background processes.
- `ExecuteAsync` completes when **all** pipeline background tasks have finished — and it cancels the flow token in
  its `finally` (see §13 for what that means for detached handles).
- A **source fault** surfaces through `ExecuteAsync` — an `AggregateException` wrapping the inner error.
- **Cancellation** goes through the test token (`TestContext.Current.CancellationToken` + `[Fact(Timeout = …)]`).

### Dynamic (timing-driven) source — start before writing

For a bounded input (`ManualSeq`) you must not write **before** the pipeline starts — `EnqueueAsync` would block
forever (the channel is full and no reader is running yet). The correct order:

```csharp
var seq = new ManualSeq<int>(capacity: 16, hold: true, ct);

// 1. Start without awaiting — the pipeline is built, ExecuteAsync runs in the background.
var runTask = flow.ExecuteAsync(ct);

// 2. Write on the fly (backpressure is drained by the background pipeline).
await seq.EnqueueAsync(1);
await Task.Delay(120, ct);
await seq.EnqueueAsync(2);

// 3. Finish the write side.
seq.Complete();

// 4. Wait for the pipeline.
var output = await runTask;

// 5. Assert.
Assert.CarrierEqual(seq.Snapshot(), output);
```

If `ExecuteAsync` throws (fault), `await runTask` throws `AggregateException` and the drain is unavailable;
assert the fault with `Assert.ThrowsAsync<AggregateException>(() => runTask)`.

## 2. `CarrierSeq<T>` — static input

A fluent builder for a `Carrier<T>` sequence; it is itself an `IEnumerable<Carrier<T>>` and can be passed
straight into `flow.On(...)`.

```csharp
var input = CarrierSeq<int>.Create()
    .Item(1, 10)           // value + watermark
    .Bare(30)              // bare progress (watermark only)
    .Item(2)               // value without a watermark
    .Item(new Carrier<int>(Watermark.Nothing));   // a ready-made envelope

flow.On(input).EmitAsyncConsumator()...;
```

Fluent methods: `Item(T value, long watermark)`, `Item(T value)`, `Bare(long watermark)`, `Item(Carrier<T>)`.
Convenience factories (all `params`):

- `CarrierSeq<T>.CreateSeqValues((1, 10), (2, 20))` — `(value, watermark)` pairs;
- `CarrierSeq<T>.CreateSeqValues([1, 2, 3])` — plain values, no watermarks;
- `CarrierSeq<T>.CreateSeqWatermarks(10, 20, 30)` — bare progress carriers.

## 3. `ManualSeq<T>` — manual injection with backpressure

A bounded channel over `Carrier<T>` for scenarios where data is written with timing or on the fly.

```csharp
var seq = new ManualSeq<int>(capacity: 16, hold: true, TestContext.Current.CancellationToken);
```

- `EnqueueAsync(T item, long watermark = Watermark.NothingValue)` — a value;
- `EnqueueAsync(long watermark)` — bare progress;
- `Complete(Exception? ex = null)` — normal or fault completion of the writer;
- `ReadAllAsync()` / `ReadAllValuesAsync()` — pipeline input (`flow.On(seq.ReadAllAsync())` yields a `Carrier<T>` surface);
- `Snapshot()` / `SnapshotValues()` — the recorded input as `IReadOnlyList<Carrier<T>>` / `IReadOnlyList<T>`
  (bare carriers are skipped in the values projection).
  Available only with `hold: true`; otherwise — `InvalidOperationException` (fail-fast, not a silent empty).

Example (timing scenario + input/output comparison):

```csharp
var seq = new ManualSeq<int>(capacity: 16, hold: true, ct);
var runTask = flow.ExecuteAsync(ct);

await seq.EnqueueAsync(1);
await Task.Delay(120, ct);
await seq.EnqueueAsync(2);

seq.Complete();
var output = await runTask;

Assert.CarrierEqual(seq.Snapshot(), output);   // input == output
```

## 4. `NotifiedChannel<T>` — channel with a readiness signal

A bounded `Conduit` that can disable readiness — for adapter tests
(`ObservableReader`, `ObservableWriter`, `Cursor`, `Spooler` and their observable compositions).

```csharp
var channel = new NotifiedChannel<int>(1);          // capacity 1 — real backpressure
var writer  = channel.GetWriter(canNotify: true);    // IAsyncProducator<int>
var reader  = channel.GetReader(canNotify: true);    // IAsyncConsumator<int>
```

- With `canNotify: false` the reader/writer is not a notifier: the `Observable*` adapters create an internal
  bridge (`EventTask`) and behave through `WaitToReadAsync`/`WaitToWriteAsync`.
- **Readiness semantics differ by `canNotify`**:
  - `canNotify: true` — `OnReady` fires whenever write capacity frees (level-triggered on the full→free
    transition); a rejected write is **not** required to arm it. Deterministic scenarios: "capacity freed →
    OnReady", "completion → readiness signal".
  - `canNotify: false` — the bridge is **miss-armed**: `OnReady` fires only after a rejected write declared the
    miss ("a rejected write arms the signal"), and the adapter retries through `WaitToWriteAsync`/`WaitToReadAsync`.

## 5. `ReadOnlyQueue<T>` — the output sink

The queue into which `.Sink(out var queue)` collects the result. Full drain:

```csharp
var output = queue.TakeAll(TestContext.Current.CancellationToken);   // IReadOnlyList<T>
```

- `TakeAll` is safe under concurrent consumption: a pending take that observes the collection completing
  while empty is treated as end-of-stream (not an exception).
- `IsCompleted` — whether the queue is completed and drained.
- Only `TakeAll` is exposed to consumers — per-item `Take` is intentionally not published
  (the queue is unbackpressured; the full drain at the end is the only needed scenario).

## 6. `ToFlat` — unpacking chunks

`TestHelper.ToFlat` — an extension over `IEnumerable<Carrier<Chunk<T>>>`: each chunk is unpacked into flat
`Carrier<T>` (values with the chunk's watermark), a bare chunk becomes a bare carrier.

```csharp
Assert.CarrierEqual(seq.Snapshot(), windows.ToFlat());
```

Use it when the operator emits chunks and the comparison is more convenient over the flat stream of values.

## 7. `Assert.CarrierEqual` — progress-invariant checking

```csharp
Assert.CarrierEqual<IEnumerable<Carrier<T>> expected, IEnumerable<Carrier<T>> actual>
```

A progress-faithful comparison:
- the values of `expected` appear in `actual` in order (value match);
- the watermark never regresses and never **leads** the progress the input delivered up to that position;
- the final progress of `actual` closes on the maximum of `expected`;
- extra bare carriers in `actual` are allowed (the envelope shape is internal to the operator);
- `Watermark.Nothing` counts neither as a progress claim nor as a regression.

`expected` is the boundary specification: a `CarrierSeq<T>` or a `ManualSeq<T>.Snapshot()`.

## 8. Backpressure — slow producers and gated sinks

Backpressure enters a pipeline from two sides, and both are testable:

- **Source side**: the upstream producer's internal delay. A `ManualSeq<T>` written with gaps is a bounded
  source whose write cadence throttles the pipeline's input. For operators with an idle timer (e.g. a warming
  linger), the gaps must exceed the timer so partial state is flushed between arrivals.

- **Sink side**: the downstream acceptance rate. `Throttle` — a periodic `CompleteSignal` used as the
  `Sink`'s `moveNext` gate — lets the sink accept exactly one item per interval, so the pipeline's output
  backs up deterministically.

### Source-side example — a slow producer

```csharp
var seq = new ManualSeq<int>(capacity: 16, hold: true, TestContext.Current.CancellationToken);
await using var flow = new FlowSource();

flow.On(seq.ReadAllAsync()).EmitAsyncConsumator()
    .Warming(DefaultOptions() with { SegmentTtl = TimeSpan.FromMilliseconds(20) })
    .For<int>().Of<int, string>().Use<ValueToKeyMapper, QueueAccumulator>()
    .Prefetch(jobFactory, policy)
    .Sink(out var queue);

var runTask = flow.ExecuteAsync(TestContext.Current.CancellationToken);   // start before writing

for (var i = 1; i <= 5; i++)
{
    await seq.EnqueueAsync(i, i * 10);
    await Task.Delay(30, TestContext.Current.CancellationToken);           // the source backpressure
}

seq.Complete();
await runTask;

var output = queue.TakeAll(TestContext.Current.CancellationToken);
Assert.CarrierEqual(seq.Snapshot(), output.OnlyPassthroughAndAccumulated());
```

The 30 ms producer delay is the source backpressure; the 20 ms linger flushes each partial batch between
arrivals.

### Sink-side example — a `Throttle` gate

```csharp
await using var flow = new FlowSource();
using var throttle = new Throttle(TimeSpan.FromMilliseconds(5), TestContext.Current.CancellationToken);
throttle.Resume();                       // one signal per 5 ms — one sink item per cadence

flow.On(input).EmitAsyncConsumator()
    .Warming(options)
    .For<int>().Of<int, string>().Use<ValueToKeyMapper, QueueAccumulator>()
    .Prefetch(jobFactory, policy)
    .Sink(out var queue, moveNext: throttle);   // implicit Throttle → CompleteSignal

await flow.ExecuteAsync(TestContext.Current.CancellationToken);
var output = queue.TakeAll(TestContext.Current.CancellationToken);

Assert.CarrierEqual(input, output.OnlyPassthroughAndAccumulated());
```

- `Throttle` is created paused; `Resume()` starts the cadence, `Pause()`/`Resume()` alternate phases.
- It converts implicitly to `CompleteSignal`, so it can be passed straight into `Sink(moveNext: …)`.
- A fully manual gate (calling `CompleteSignal.Signal()` directly) is discouraged in tests: only a
  synchronous `Signal()` is exposed, which cannot react to the flow's internal state — the periodic cadence
  keeps the backpressure deterministic instead of guesswork.

## 9. Worked example — count chunking

```csharp
[Fact(Timeout = 2_000)]
public async Task CountChunking_FlushesBySize()
{
    await using var flow = new FlowSource();
    var seq = new ManualSeq<int>(capacity: 16, hold: true, TestContext.Current.CancellationToken);

    var runTask = flow.ExecuteAsync(TestContext.Current.CancellationToken);

    for (var i = 1; i <= 5; i++)
        await seq.EnqueueAsync(i);

    seq.Complete();

    var windows = await runTask;

    Assert.Equal(3, windows.Count);                        // [1,2],[3,4],[5]
    Assert.CarrierEqual(seq.Snapshot(), windows.ToFlat()); // all values in order
}
```

## 10. Emit-sink surfaces and the per-block rule

`flow.On(...)` opens a pipeline on one of **five** emit surfaces, and `.Sink(...)` closes it:

| Surface                      | Chain family                 | Source block                    |
|------------------------------|------------------------------|---------------------------------|
| `EmitConsumator()`           | `Fuse<IConsumator<T>>`       | synchronous pull                |
| `EmitAsyncConsumator()`      | `Fuse<IAsyncConsumator<T>>`  | asynchronous pull               |
| `EmitProducator()`           | `Fuse<IProducator<T>>`       | synchronous push                |
| `EmitAsyncProducator()`      | `Fuse<IAsyncProducator<T>>`  | asynchronous push               |
| `EmitAsyncEnumerator()`      | `Fuse<IAsyncEnumerator<T>>`  | .NET enumerator — **passive** (§13) |

- The consumator surfaces accept `notify` — `EmitAsyncConsumator(notify: false)` disables readiness callbacks.
  The flag changes how downstream `ObservableReader` adapters receive readiness:
  - `notify: true` (default) — the exposed reader is itself a ready-notifier (`NotifiedChannel.ChannelReader`,
    `CanNotify: true`); `ObservableReader` passes `OnReady` straight through to the conduit and does **not**
    create its internal `EventTask` bridge (`_eventer == null`).
  - `notify: false` — the reader is a plain async consumator; `ObservableReader` creates the `EventTask<bool>`
    bridge, which is miss-armed: a failed read observes `WaitToReadAsync` and retries when it completes.
  Diagnostic consequence: with `notify: true` there is no bridge, so trace hooks placed inside the bridge never
  fire — switch to `notify: false` to exercise (and instrument) the bridge path.
- Every family has both `Sink(out var queue, ...)` and a discard `Sink(...)` (no queue — used e.g. in benchmarks
  where reading the output must not be measured); the push families add `Sink(..., notify, moveNext)`.

### Per-block rule

Product operators have a **fixed** input/output family. Test each block in isolation: pick the emit surface matching
its input and let the matching `Sink` close it. The SDK provides **no cross-family map bridges**:

```csharp
flow.On(input).EmitAsyncConsumator()
    .Warming(options)...
    .Sink(out var queue);
```

Transform values with the product's own operators instead:

```csharp
flow.On(input).EmitAsyncConsumator()
    .Map().To<int>().Use(new TimesTenMapper())
    .Sink(out var queue);
```

### Removed pull-era APIs

These helpers no longer exist — the emit-sink model is the only one:

- `Consume(out var reader)` and channel readers — replaced by `Sink(out var queue)` + `queue.TakeAll(...)`;
- `OnEnumeratorSource(out var writer, ...)` — replaced by `EmitAsyncEnumerator()`;
- `ToAsyncEnumerator` / `ToAsyncConsumator` and the old `ToProducator` / `ToConsumator` / `ToAsyncProducator` map
  pipes — replaced by the product's `Map().To(...).Use(...)`.

## 11. Test organization

- **One subject, one partial class, one file per concern area**: a `public static partial class XxxTests` with a
  nested `public sealed class` per area (`Reading`, `Waiting`, `Cancellation`, `Faults`, `Disposal`, …), one partial
  file per area (`XxxTests.Reading.cs`, `XxxTests.Faults.cs`, …).
- **Shared helpers live in the base partial file**: factories, fake enumerators/consumators, the watchdog helper,
  the shared `TimeoutMs` constant.
- **A class-level doc comment** states what is under test and the approach (instance-level vs pipeline).
- **Timeout on every async test**: `[Fact(Timeout = TimeoutMs)]` / `[Theory(Timeout = TimeoutMs)]`; pass
  `TestContext.Current.CancellationToken` to every method that accepts a token (enforced by xUnit1051).
- **Genuinely timing-sensitive tests** use `[FlakyFact(Timeout = ...)]` (`Steelax.XUnit.v3.Flaky`); the first
  argument is the retry count — `[FlakyFact(30, Timeout = TimeoutMs)]` retries up to 30 times.
- **`Assert.WaitUntil(() => condition, ct)`** polls a condition (e.g. "the warm job has started") deterministically
  and fails with the cancellation token (or a custom message) instead of sleeping a fixed delay.

### Diagnosing intermittent hangs

When a pipeline hangs intermittently, turn the hang into a bounded, reproducible failure:

- **Bound the blocking point**: wrap the park in the operator under test (`WaitToReadAsync` / the internal
  `WaitAsync`) with a bounded wait — `await _fanIn.WaitAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(1))` — and
  on timeout `Trace.WriteLine` the internal state (ready mask, round-robin offset, barrier completion). With
  `[assembly: CaptureTrace]` the line lands in the failed test's output; the captured state tells you which
  source stopped signalling.
- **Reproduce**: run the test in a batch loop (`dotnet test --filter FullyQualifiedName~...`) or wrap it in
  `[FlakyFact(30, ...)]` so a single run retries until the race is hit; collect several stuck states before
  theorizing.
- **A/B isolate**: toggle a single configuration (e.g. `notify: false` vs the default, a channel capacity) and
  re-run the batch — the side that stops failing is the trigger.
- **Bound the test itself**: instead of relying only on `[Fact(Timeout = …)]`, drive with a linked token that
  cancels deterministically:
  `using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
  cts.CancelAfter(TimeoutMs); await flow.ExecuteAsync(cts.Token);`
  A hang then surfaces as a cancellation/fault instead of a silent 2 s timeout.

### Shared test projects and global usings

- **`tests/Steelax.Pufflow.Xunit.Assert`** extends the xunit `Assert` as a **partial class in the `Xunit`
  namespace** (not the SDK project) — it carries the flow-specific asserts: `Assert.CarrierEqual`, `Assert.WaitUntil`,
  `Assert.OrderIncreasing`. Test projects reference it directly.
- Every test project has a **`GlobalUsings.cs`** with `global using Xunit;` (+ project-local usings, e.g.
  `Steelax.Pufflow.Abstractions`, `Steelax.Pufflow.Adapters`) and `[assembly: CaptureTrace]` — a tracing hook that
  surfaces `FlowContext` diagnostics when a test fails.
- **`Assert.OrderIncreasing(source, strictly, comparer?)`** — asserts a sequence is monotonic: with
  `strictly: false` repeated values are allowed only as **consecutive duplicates** (the same watermark landing in
  two adjacent windows); any non-increasing pair fails. The canonical check for "progress never regresses".

### Black-box vs instance-level

- **Black-box** (`Steelax.Pufflow.Test.Sdk.Tests`, operator tests): build a pipeline
  `flow.On(input).EmitX().operator().Sink(...)` and assert on the drained queue.
- **Instance-level** (adapters, `FlowContext`): drive the block directly without `FlowSource` (see §12).
- **Generator tests** (`Steelax.Pufflow.Generator.Tests`) run `GetFlowGenerator` on source snippets via
  `TestMarshal.RunGenerator(...)` and assert the emitted `Configure(...)` markers with
  `TestMarshal.ConfigureMarkerPattern(...)`; the `NoCompilationSources/*.cs` files are embedded resources used as
  uncompilable-shape fixtures (faulty layouts the generator must not choke on).

## 12. Instance-level adapter tests

Adapters (`AsyncConsumatorByEnumerator`, `AsyncEnumeratorByConsumator`) are tested **without `FlowSource` and without
the SDK surface** — drive the instance directly. The deterministic source is `NotifiedChannel<T>` (bounded → real
backpressure, optional readiness):

```csharp
var channel = new NotifiedChannel<int>(1);
var enumerator = new AsyncEnumeratorByConsumator<int>(channel.GetReader(canNotify: false));
var writer = channel.GetWriter();

Assert.True(writer.TryWrite(1));              // capacity 1 — a second TryWrite fails until the pull
Assert.True(await enumerator.MoveNextAsync());
Assert.Equal(1, enumerator.Current);
```

Guidelines:

- **`canNotify` toggle** — `GetReader(canNotify: false)` proves the wait-bridge fallback works
  (`WaitToReadAsync` instead of readiness callbacks).
- **Watchdog against hangs** — register a callback that completes the source with `OperationCanceledException` when
  the test token cancels, so a parked wait unblocks on timeout. Pair it with `[Fact(Timeout = ...)]`. For
  `AsyncConsumatorByEnumerator` the watchdog is built in: the constructor registers the token on its completion
  signal.
- **Deterministic parked-wait** — assert the wait is pending *before* writing, then write, then await:
  `var pending = enumerator.MoveNextAsync().AsTask(); Assert.False(pending.IsCompleted); writer.TryWrite(7); …`
  (the source's awaitable genuinely does not complete synchronously on an open empty channel).
- **Complete before a drain loop** — a `while (await MoveNextAsync())` loop parks forever on an open empty source;
  call `TryComplete()` before the loop.
- **Faults and disposal edges use tiny fakes** (`TrackingEnumerator`, `FaultingEnumerator`, `ThrowingConsumator`) —
  deterministic and clearer than forcing a fault through a channel.

## 13. `EmitAsyncEnumerator` is passive — and `ExecuteAsync` cancels the flow token

`EmitAsyncEnumerator()` wraps an `IAsyncEnumerable<T>` into an enumerator **without registering a background
process**. Two consequences:

- There is nothing for `ExecuteAsync` to wait for: it returns immediately and **cancels the flow token in its
  `finally`**. A detached enumerator created with the flow token then reads as an empty stream.
- To consume a detached enumerator, drive it directly and skip `ExecuteAsync`:

```csharp
await using var flow = new FlowSource();
flow.On(Enumerable.Range(1, 5)).EmitAsyncEnumerator().Detach(out var enumerator);

while (await enumerator.MoveNextAsync()) ...   // no ExecuteAsync — it would cancel the token
await enumerator.DisposeAsync();
```

The same idea applies to **enumerator↔consumator transition tests**: use minimal identity `[Flow]` blocks
(`TestFlowTransition<T>`) crossed with `.Next(...)` and assert the values flow through the generator's adapter
wrappers — identity only, never a selector: we are testing the transition, not a map.

## 14. Incremental consumption of `ReadOnlyQueue`

`TakeAll` is the full drain. For **incremental** reads while the pipeline is still running (e.g. heartbeat tests that
advance a manual clock between reads) use `GetConsumingEnumerable` — one item per iteration, ending at completion:

```csharp
await using var items = queue.GetConsumingEnumerable(TestContext.Current.CancellationToken)
    .GetAsyncEnumerator(TestContext.Current.CancellationToken);   // the token goes on both calls (xUnit1051)

Assert.True(await items.MoveNextAsync());
var first = items.Current;
// ... interleave with time.Advance(...) / writes ...
```

`GetConsumingEnumerable` is safe under concurrent consumption: a pending take that observes the collection completing
while empty is end-of-stream, not an exception. One consumer per queue — concurrent enumerables would split the items.

## 15. The `Watermark` model

`Watermark` (in `Steelax.Pufflow.Progress`) is a monotonic timestamp over `Environment.TickCount64` — a
millisecond counter from system startup, immune to wall-clock adjustments and DST. Test-relevant facts:

- **`default(Watermark)` is `Watermark.Nothing`** (internal `+1` bias keeps `0` a legitimate tick): use
  `Watermark.From(long)` for explicit ticks, `0` included.
- **`Watermark.Completed`** (`long.MaxValue`) is a **marker, not a stream value**: strictly greater than every
  real tick, it must never be emitted into a stream. Use it to confirm "the whole stream processed" —
  `tracker.SetProgress(Watermark.Completed)` flushes every open window.
- **Special watermarks** (`IsSpecial`, i.e. at or below `Nothing` in the logical space) carry no progress claim:
  `WatermarkTracker.SetProgress` ignores them, `Assert.CarrierEqual` treats them as neither a claim nor a
  regression, and a carrier built with `Watermark.Nothing` is a bare envelope (`HasWatermark == false`).
- Arithmetic is saturating: `Watermark.Add(long | TimeSpan)` and `Max(other)`; comparison operators and
  implicit `long` conversion are defined (use `(long)wm` or `wm.Add(1)` for "next tick").

```csharp
Assert.True(Watermark.Nothing.IsNothing);
Assert.True(default(Watermark) == Watermark.Nothing);
Assert.True(Watermark.From(0) > Watermark.Nothing);          // 0 is a real tick
Assert.True(Watermark.Completed > Watermark.FromEnvironmentTicks());   // beyond any real tick
```

## 16. Kafka operator tests — in-memory consumer

`KafkaSource<TKey,TValue>` (an **infinite** push source) is unit-tested without a broker through
`TestConsumer<TKey,TValue>` (in `tests/.../Kafka.Tests/Common`). It is a channel-backed fake `IConsumer`:

- `Writer` — a `ChannelWriter<KeyValuePair<TKey,TValue>>` materializing records (topic `"default"`, partition 0,
  incrementing offsets, timestamp from the given `TimeProvider`);
- records `StoreOffset`/`Commit` into inspectable dictionaries, records `Pause`/`Resume`/`Seek`
  (`PausedPartitions`, `Seeks`) and re-delivers a seeked record after resume — the Blocked-backpressure path;
- **`Close()` completes the channel**; once completed and drained, `Consume` throws
  `TestChannelCompletedException` — the deterministic end-of-stream marker.

The source has no natural EOS, so a test ends the stream and surfaces the outcome through the pipeline:

```csharp
var consumer = new TestConsumer<string, string>(timeProvider: null);
var tracker = WatermarkTracker.Create();
var provider = new TestWatermarkProvider();          // strictly-increasing watermarks

await using var flow = new FlowSource();
flow
    .OnKafkaSource(DefaultOptions())
    .Watch(tracker)
    .HandleExceptionWhen(ex => ex is not TestChannelCompletedException)
    .CustomProviders(provider, null)
    .Use(consumer)
    .Sink(out var queue);

var runTask = flow.ExecuteAsync(cts.Token);

// write records, then end the stream deterministically:
Assert.True(consumer.Writer.TryWrite(new KeyValuePair<string, string>("k", "v")));
consumer.Writer.TryComplete();                       // EOS → TestChannelCompletedException

var aggregate = await Assert.ThrowsAsync<AggregateException>(() => runTask);
Assert.IsType<TestChannelCompletedException>(Assert.Single(aggregate.InnerExceptions));
var items = queue.TakeAll(CancellationToken.None);
```

Guidelines:

- **`KafkaSourceOptions`** — ctor takes the lifecycle interval; `WindowSize`, `WindowLifetime`,
  `EmergencyCapacity`, `ProgressInterval`, `IdleDueTime` are `required` init properties. Small timings
  (tens of ms) keep idle/progress tests fast; `with { EmergencyCapacity = 2 }` reaches `Blocked` backpressure fast.
- **`HandleExceptionWhen(...)` is mandatory** to filter the EOS marker out of the error policy: any *other*
  exception still faults the pipeline, so real bugs are not swallowed.
- **Backpressure assertions** are state-based on the fake: a gated sink (`Sink(out var queue, moveNext: throttle)`)
  makes the source fall into `Blocked` → `consumer.Seeks`/`PausedPartitions` fill; releasing the gate resumes and
  every record is delivered without loss.
- **Watermark provider**: subclass `WatermarkProvider` with `Interlocked.Increment` for strictly-advancing ticks
  (assert "progress never regresses" via `Assert.OrderIncreasing`); the default `WatermarkProvider.System` reads
  environment ticks, which legitimately repeat within one millisecond.
- **Progress/commit tests** confirm the whole stream once: `tracker.SetProgress(Watermark.Completed)` (see §15),
  then assert the consumer's recorded committed offsets.

### Carrier projections — `TestHelper`

The Kafka tests share a `TestHelper` (in the `Steelax.Pufflow.Operators.Kafka.Tests` namespace) for unpacking the
emitted `Carrier<ConsumeResult<TKey,TValue>>` envelopes:

- `items.ToValues()` — `IEnumerable<Carrier<T>>` → the carried values (`HasValue` only);
- `items.ToWatermarks()` — → `IEnumerable<long>` (`HasWatermark` only, via the implicit `long` conversion);
- `TestHelper.ToResultValues(items.ToValues())` — `IEnumerable<ConsumeResult<TKey,TValue>>` → `Message.Value`.

After `ToValues()` the element is the carried `ConsumeResult`, so read `it.Message.Value` (or use
`ToResultValues`) — the `ConsumeResult.Value` shortcut is deprecated.

## 17. Integration tests against a real broker

Container tests (`IntegrationTests*`, require Docker) follow the `ApplicationFixture` pattern:

- `ApplicationFixture : IAsyncLifetime` registered as `[assembly: AssemblyFixture(typeof(ApplicationFixture))]`
  — one container per assembly. It builds
  `new KafkaBuilder("confluentinc/cp-kafka:7.5.12").WithKRaft().WithVendor(KafkaVendor.Confluent)`
  (a tmpfs data volume keeps large seeded topics fast) and starts/stops it in `InitializeAsync`/`DisposeAsync`.
- Container tests opt into a **sequential collection** so broker state never interleaves:
  `[Collection(TestCollections.Sequential)]` backed by
  `[CollectionDefinition("Sequential", DisableParallelization = true)]`.
- Shared helpers: `CreateTopicName()` (unique per test via `[CallerMemberName]` + GUID), `EnsureTopicAsync`
  (AdminClient `CreateTopicsAsync`), `ProduceAsync` (round-robin over partitions), `CreateConsumer`.
- **`EnableAutoOffsetStore = false` is required** for the pipeline consumer — the source stores offsets explicitly
  via `StoreOffset` (librdkafka rejects auto-store with `RD_KAFKA_RESP_ERR__INVALID_ARG`); combine it with
  `EnableAutoCommit = true` + `AutoCommitIntervalMs` to observe commits.
- The source is infinite: start `runTask = flow.ExecuteAsync(cts.Token)` in the background and **never await it
  directly**. End deterministically via the stop pattern — cancel the token and expect the cancellation to surface:

```csharp
await cts.CancelAsync();
await Assert.ThrowsAnyAsync<OperationCanceledException>(() => runTask);
```

### Scenario catalogue

What the broker integration suite covers (each concern is its own partial file — `Consumption`, `Idle`,
`Partitions`, `Backpressure`):

- **Delivery order + watermarks** — records arrive in order; with the system provider progress is non-decreasing
  (never assert "every record carries a real watermark" — see §19);
- **Commits** — `tracker.SetProgress(Watermark.Completed)` → the stored offsets are committed by the auto-commit
  interval (`consumer.Committed(...)` advances), and a **restart in the same group** resumes from the committed
  offset (no redelivery);
- **Idle** — an empty topic produces bare progress markers but never a record; with small client timeouts the
  source stays alive beyond `Session.TimeoutMs`/`MaxPollIntervalMs` and still consumes messages produced later;
- **Partitioning** — a multi-partition topic (round-robin produce) is fully consumed; multiple topics in one
  consumer deliver records from all of them (the window key space ties on the topic name);
- **Backpressure** — a gated sink fills the parking buffer, the source reaches `Blocked` on the real broker
  (seek/pause) without faulting, and releasing the gate delivers everything without loss;
- **Volume / pool saturation** — produce well above `WindowSize` (e.g. 300 records against a pool of 4) to
  exercise window rotation, consolidation and repeated flushes.

## 18. Benchmarking with the SDK

The benchmark project reuses the same sources/sinks so measured numbers stay honest:

- **Discard sinks**: `.Sink()` (no queue) closes a chain without measuring output reads; for a type the generic
  sink cannot handle (e.g. `Chunk<T>` that must be disposed to return the pooled buffer) write a tiny `[Flow]`
  block and terminate with `.End(ChunkNullSink<int>.Configure())`.
- **Manual pull of a pipeline output**: a push source can be turned pull and detached without a sink —
  `KafkaSource → Buffering(capacity) → Detach(out var reader)` (see §10/§13 for the passive-enumerator caveat).
- **Measure only processing**: build the pipeline in `[IterationSetup]` and measure `await _flow.ExecuteAsync(...)`
  with `[BenchmarkCancellation]`; keep everything that can jitter (container start, subscription, group join,
  prefetch warm-up) outside the measured method and dispose in `[IterationCleanup]`.
- **Seed once, read many** (Kafka): produce the topic once in `[GlobalSetup]`, then every scenario/iteration reads
  the same stream through a **fresh consumer group with `AutoOffsetReset = Earliest`** — committed offsets are
  per-group, so each iteration starts at offset 0 without re-production.
- `OperationsPerInvoke = N` normalizes throughput to per-record cost; `[MemoryDiagnoser]` reports the allocation
  overhead of the pipeline envelope (the SDK/pipeline primitives are pooled — expect ≈ the raw consumer's
  allocation).

## 19. Infinite sources: bounded collection and shutdown

A source with no end-of-stream (e.g. Kafka) never completes its output queue on its own — `TakeAll` and a
`GetConsumingEnumerable` collector run until the sink completes the queue, which happens only when the flow stops.
Consequences:

- **Collect a bounded number of records, never the whole stream**: a `CollectExactlyAsync(queue, count, ct)`-style
  helper reads until `count` record-carrying items are seen and breaks — it does not wait for completion.
- **Sample "what arrived" with a bounded drain**: wait for the interval, then drain with a short-lived token —
  `using var drain = CancellationTokenSource.CreateLinkedTokenSource(ct); drain.CancelAfter(...);` and
  `try { await CollectIntoAsync(queue, items, drain.Token); } catch (OperationCanceledException) { }`.
- **Never await a read-until-completed collector** for an infinite source — the earlier design of the Kafka
  integration tests hung on `await collectTask` for exactly this reason (§17's stop pattern is the only
  stream-independent wait).
- **One consumer per queue** — do not start a second incremental read while a collector is running (see §14).

**Shutdown — the stop pattern** (§17): cancel the flow token, then
`await Assert.ThrowsAnyAsync<OperationCanceledException>(() => runTask)`. The external token interrupts
`ExecuteAsync`'s `WithCancellation`, so the task ends with `TaskCanceledException` (a subclass of
`OperationCanceledException`) — **not** `AggregateException`. The aggregate surfaces when the flow stops through its
*internal* cancellation (`DisposeAsync`, end-of-stream fault), which is why finite-pipeline tests assert
`Assert.ThrowsAsync<AggregateException>` instead. A shared `StopAsync(runTask, cts)` helper keeps this consistent
across integration tests.

**Watermark caveat on a real broker**: with the system provider (`WatermarkProvider.System`, 1 ms ticks), records
consumed within the same millisecond share a tick and are emitted with `Watermark.Nothing` — do not assert "every
record carries a real watermark"; assert progress is non-decreasing (`Assert.OrderIncreasing` with
`strictly: false` over `ToWatermarks()`). The in-memory tests avoid this by subclassing `WatermarkProvider` with
strictly-increasing ticks (§16).

## 20. `MergeSources` — testing multi-source merges

`MergeSources` combines several `IAsyncConsumator<Carrier<T>>` pull sources into one stream. Test it by detaching
each source from its own pipeline and merging them into one sink:

```csharp
await using var flow = new FlowSource();

flow.On(seqA.ReadAllAsync()).EmitAsyncConsumator(notify: false).Detach(out var sourceA);
flow.On(seqB.ReadAllAsync()).EmitAsyncConsumator(notify: false).Detach(out var sourceB);
flow.MergeSources(sourceA, sourceB).Sink(out var queue);

await flow.ExecuteAsync(TestContext.Current.CancellationToken);
var results = queue.TakeAll(TestContext.Current.CancellationToken);
```

Guidelines:

- **`notify: false` on the emit surfaces is the general case**: the merge consumes raw async consumators through
  the `ObservableReader` `EventTask` bridge (see §10). The default `notify: true` (conduit-ready-notifier
  pass-through) is a narrower path — use `notify: false` unless the conduit path itself is the point.
- **Global interleaving is non-deterministic**: the sources run concurrently, so a single concatenated
  `Assert.CarrierEqual` over all inputs is invalid. Per-source order, however, is always preserved.
- **Recipe for multi-source assertions**:
  - give each source a **disjoint value domain** (e.g. steps 3/5/7, or non-overlapping ranges) so every value's
    origin is decidable by value alone;
  - assert **per-source subsequences** (`values.Where(v => v % 3 == 0)` equals `[3, 6, 9]`);
  - assert the **total set** by sorting both sides (`values.Sort()` vs the sorted combined expectation);
  - assert **progress** with `Assert.OrderIncreasing(progress, false)` over the watermark-carrying carriers;
  - assert the **terminal envelope**: `results[^1]` is a bare carrier carrying the maximum watermark seen across
    the sources.
- **Single-source merges are fully deterministic**: `Assert.CarrierEqual(input, results)` holds — each value that
  closes a round carries the round watermark (min over active sources), bare carriers appear only on source
  completion, and the stream closes with a bare carrier restoring the input maximum.
- **Envelope shape is internal**: data carriers may carry round watermarks or `Nothing`, and extra bare carriers
  are allowed — `Assert.CarrierEqual` is progress-faithful, not envelope-faithful.
- **Empty and watermark-less sources complete cleanly**: no terminal bare carrier is emitted when no real progress
  was ever reported (the barrier holds `Nothing`), and an empty source among live ones must not stall the merge.

## 21. Warming operator — the builder chain and the union output

The warming operator holds warmable keys' values back until their batch warms, then releases them as a
`WarmOutput` union. It is wired through its own builder:

```csharp
flow.On(input).EmitAsyncConsumator()
    .Warming(options)
    .For<int>()                                 // TKey
    .Of<int, string>()                          // TGroup, TWarm — TGroup presets to TValue
    .Use<ValueToKeyMapper, QueueAccumulator>()  // TKeySelector, TAccumulator
    .Prefetch(jobFactory, policy)
    .Sink(out var queue);
```

- **`TKeySelector`** — a struct combining the mapper and the hasher: `struct, IMapper<TValue, TKey>, IHashProvider<TKey>`.
  There is **no separate hasher type** — it is fused into the selector.
- **`TAccumulator`** — a struct buffer contract `IWeightedBuffer<TValue, TGroup>, IResettable`:
  `int Append(TValue)` (returns the added weight), `bool TryTake(out TGroup, out int weight)`,
  `bool TryReset()`. Two test doubles cover the shapes: a **collapse** accumulator (one joined group per key)
  and a **queue** accumulator (TGroup == TValue, one value per group).
- **`Of<TGroup, TWarm>()`** — TGroup is optional (presets to TValue), so a queue accumulator needs only
  `Of<TWarm>()`.

### The union output

`WarmOutput<TKey, TValue, TGroup, TWarm>` is a 4-state union; `State` is the switch discriminator, and each
payload has a state-guarded accessor (throws when accessed under the wrong state):

| `WarmOutputState` | Accessor                        | Payload                      |
|-------------------|---------------------------------|------------------------------|
| `Passthrough`     | `Passthrough`                   | `TValue`                     |
| `Accumulated`     | `Accumulated`                   | `TGroup`                     |
| `Warmed`          | `WarmedKey`                     | `TKey` (warming, no data)    |
| `WarmedValue`     | `WarmedValue`                   | `KeyValuePair<TKey, TWarm>`  |

Bare carriers (`HasValue == false`) carry only progress: a batch covering watermark after its groups, and the
final global draft at stream end.

### Order semantics — read before asserting

**Value order is not preserved in a mixed stream**: passthrough values flow immediately, while warmable values
are held back until their batch completes. Consequently:

- `Assert.CarrierEqual(input, output.OnlyPassthroughAndAccumulated())` is valid **only for homogeneous cases**:
  all-passthrough (`OnlyPassthrough`), or all-warmable with the queue accumulator (`OnlyPassthroughAndAccumulated`,
  TGroup == TValue — every value comes out as its own group, groups in batch order).
- For **mixed** streams assert per-kind facts instead: `Values(...) + Groups(...)` totals the input, group/warm
  keys per key, and progress via `Assert.OrderIncreasing(ProgressTuple(...).Where(!IsNothing), false)`.
- **The per-value progress invariant**: a value's emitted watermark must never be lower than its own source
  watermark, and the real watermarks across the stream are non-decreasing — a later passthrough must never
  overtake a held-back warmable value's progress; the covering/final draft closes on the input maximum.

### Test doubles and organization

- Accumulator doubles are **structs** (`IWeightedBuffer` + `IResettable`) with the `new()` contract — see
  `BypassWarmingTests.cs` (`ListAccumulator`, `QueueAccumulator`).
- Policies: `PredicatePolicy` for a fixed predicate (e.g. `WarmEvenOnly`), `DefaultPolicy` for warm-once
  (remembers warmed keys via `OnWarm`).
- The suite splits by area into partial files (`BypassWarmingTests.Warming.cs`, `.Passthrough.cs`,
  `.Watermark.cs`, `.Scale.cs`, `.Cancellation.cs`, `.Backpressure.cs`); the base file holds `RunAsync`,
  `DefaultOptions`, `SeqValues` and the extractors (`Values`/`Groups`/`WarmedKeys`/`ProgressTuple`/
  `IsLastProgress`).
- Timing: `DefaultOptions()` uses a huge `SegmentTtl` (seal only by size); linger tests override it with tens
  of ms; `BatchCapacity` controls batch size; `MaxConcurrency`/`MaxQueued` bound in-flight batches.

## Cheat-sheet

1. **Static input** — `await ExecuteAsync`, then `TakeAll`.
2. **Dynamic input** — `runTask = ExecuteAsync(ct)` **before** writing, then write/complete/await.
3. **Fault** — surfaces through `ExecuteAsync` (`AggregateException`).
4. **Cancellation** — the test token + `[Fact(Timeout = …)]`.
5. **Input/output comparison** — `ManualSeq(hold: true).Snapshot()` vs the output via `Assert.CarrierEqual`.
6. **Chunks** — `ToFlat` for the flat comparison, `windows.Count` for boundaries.
7. **Projections** — `OnlyPassthrough` / `OnlyPassthroughAndAccumulated` (TGroup == TValue) turn a
   `WarmOutput` output back into a value stream for `Assert.CarrierEqual`.
8. **Source backpressure** — a `ManualSeq` written with gaps (the producer's delay).
9. **Sink backpressure** — `Throttle(interval, ct).Resume()` as `Sink(moveNext: throttle)`.
10. **Surfaces** — five emits (`EmitConsumator` / `EmitAsyncConsumator` / `EmitProducator` / `EmitAsyncProducator` /
    `EmitAsyncEnumerator`); test per block, no cross-family map bridges in the SDK (use product `Map().To(...)`).
11. **Adapter tests** — instance-level over `NotifiedChannel` + watchdog + `[Fact(Timeout)]`; tiny fakes for
    fault/dispose edges.
12. **Passive enumerator** — `EmitAsyncEnumerator` has no background process; `ExecuteAsync` cancels the flow token,
    so drive detached enumerators directly.
13. **Incremental reads** — `queue.GetConsumingEnumerable(ct).GetAsyncEnumerator(ct)`.
14. **Organization** — partial class per subject, nested subclass per area, helpers in the base file, `[FlakyFact]`
    for timing-sensitive tests; `[assembly: CaptureTrace]` in `GlobalUsings.cs`; flow asserts live in the
    `Xunit.Assert` project as a partial `Xunit.Assert`.
15. **Watermarks** — `default == Nothing`, `From(0)` is a real tick, `Completed` is a marker that must never be
    emitted, special watermarks carry no progress (`CarrierEqual`/`SetProgress` ignore them); check monotonicity
    with `Assert.OrderIncreasing`.
16. **Kafka unit tests** — `TestConsumer` + `TestChannelCompletedException` as the deterministic EOS;
    `HandleExceptionWhen(ex => ex is not TestChannelCompletedException)`; the outcome surfaces as
    `AggregateException`; backpressure is asserted on `Seeks`/`PausedPartitions`.
17. **Kafka integration** — `ApplicationFixture` assembly container (`KafkaBuilder(...).WithKRaft()...`),
    `[Collection(Sequential)]`, `EnableAutoOffsetStore = false`, infinite source stopped via cancel +
    `Assert.ThrowsAnyAsync<OperationCanceledException>`.
18. **Benchmarks** — discard `.Sink()` / `.End(Configure())` for null sinks, `Buffering + Detach` for manual pull,
    build in `IterationSetup`, seed the broker once and re-read via fresh Earliest groups.
19. **Infinite sources** — collect a bounded count or sample with a bounded drain (`CancelAfter`); never await a
    read-until-completed collector; stop via cancel + `Assert.ThrowsAnyAsync<OperationCanceledException>`.
20. **Carrier projections (Kafka tests)** — `TestHelper.ToValues()` / `ToWatermarks()` /
    `TestHelper.ToResultValues()`; after `ToValues()` read `it.Message.Value`.
21. **Real-broker watermarks** — same-ms records carry `Watermark.Nothing`; assert non-decreasing, not "always real".
22. **Merge** — detach each source via `EmitAsyncConsumator(notify: false).Detach(out var)` and merge into `Sink`;
    global order is non-deterministic, so assert per-source subsequences over disjoint domains + a sorted
    multiset + `Assert.OrderIncreasing(progress, false)` + a terminal bare carrier with the max watermark;
    single-source merges accept `Assert.CarrierEqual(input, results)`.
23. **Hang diagnosis** — bound the park (`WaitAsync(1s)` + `Trace.WriteLine(state)` with `[assembly: CaptureTrace]`),
    reproduce via batch loops or `[FlakyFact]`, A/B a single config toggle, and bound the test with a linked
    `cts.CancelAfter(TimeoutMs)`.
24. **Warming builder** — `For<TKey>().Of<TGroup, TWarm>().Use<TKeySelector, TAccumulator>().Prefetch(jobFactory, policy)`;
    the selector fuses the hasher (`IMapper + IHashProvider`), the accumulator is a struct
    (`IWeightedBuffer + IResettable`).
25. **WarmOutput union** — switch on `State` (`Passthrough`/`Accumulated`/`Warmed`/`WarmedValue`), read the
    state-guarded accessors; bare carriers carry only progress.
26. **Warming order semantics** — value order is not preserved in mixed streams; `CarrierEqual` is valid only
    for homogeneous cases (all-passthrough, or all-warmable + queue accumulator); for mixed streams assert
    per-kind counts + `Assert.OrderIncreasing` over real watermarks + the per-value progress invariant.
