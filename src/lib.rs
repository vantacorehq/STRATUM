use anyhow::{anyhow, Result};
use rayon::{prelude::*, ThreadPool, ThreadPoolBuilder};
use serde_json::Value;
pub mod checkpoint;

const MAX_PARALLEL_WORKERS: usize = 256;
const MAX_BATCH_RECORDS: usize = 65_536;
use std::{
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
        mpsc::{SyncSender, TrySendError},
        Arc, Mutex,
    },
    task::{Context, Poll, Waker},
    thread,
    time::{Duration, Instant},
};

#[derive(Debug)]
pub enum OperatorResult {
    Emit(Value),
    Drop,
    Buffered,
    EmitMany(Vec<Value>),
}
pub trait Operator: Send + 'static {
    fn apply(&mut self, input: Value) -> Result<OperatorResult>;
    /// Emits any buffered values when the input stream closes.
    fn finish(&mut self) -> Result<Vec<Value>> {
        Ok(Vec::new())
    }
}
struct Map<F>(F);
impl<F: FnMut(Value) -> Result<Value> + Send + 'static> Operator for Map<F> {
    fn apply(&mut self, input: Value) -> Result<OperatorResult> {
        (self.0)(input).map(OperatorResult::Emit)
    }
}
struct Filter<F>(F);
impl<F: FnMut(&Value) -> Result<bool> + Send + 'static> Operator for Filter<F> {
    fn apply(&mut self, input: Value) -> Result<OperatorResult> {
        if (self.0)(&input)? {
            Ok(OperatorResult::Emit(input))
        } else {
            Ok(OperatorResult::Drop)
        }
    }
}
struct Fold<F> {
    accumulator: Value,
    fold: F,
    seen: bool,
}
impl<F: FnMut(Value, Value) -> Result<Value> + Send + 'static> Operator for Fold<F> {
    fn apply(&mut self, input: Value) -> Result<OperatorResult> {
        let current = std::mem::replace(&mut self.accumulator, Value::Null);
        self.accumulator = (self.fold)(current, input)?;
        self.seen = true;
        Ok(OperatorResult::Buffered)
    }
    fn finish(&mut self) -> Result<Vec<Value>> {
        if self.seen {
            Ok(vec![std::mem::replace(&mut self.accumulator, Value::Null)])
        } else {
            Ok(Vec::new())
        }
    }
}

struct ParallelMap<F> {
    batch_size: usize,
    values: Vec<Value>,
    map: F,
    pool: ThreadPool,
}
impl<F: Fn(Value) -> Result<Value> + Send + Sync + 'static> ParallelMap<F> {
    fn process(&mut self) -> Result<OperatorResult> {
        let values = std::mem::replace(&mut self.values, Vec::with_capacity(self.batch_size));
        let mapped: Result<Vec<Value>> = self.pool.install(|| {
            values
                .into_par_iter()
                .map(|value| (self.map)(value))
                .collect()
        });
        Ok(OperatorResult::EmitMany(mapped?))
    }
}
impl<F: Fn(Value) -> Result<Value> + Send + Sync + 'static> Operator for ParallelMap<F> {
    fn apply(&mut self, input: Value) -> Result<OperatorResult> {
        self.values.push(input);
        if self.values.len() >= self.batch_size {
            self.process()
        } else {
            Ok(OperatorResult::Buffered)
        }
    }
    fn finish(&mut self) -> Result<Vec<Value>> {
        if self.values.is_empty() {
            return Ok(Vec::new());
        }
        match self.process()? {
            OperatorResult::EmitMany(values) => Ok(values),
            _ => Err(anyhow!("parallel map violated its batch emission contract")),
        }
    }
}

struct KeyedParallelMap<K, F> {
    batch_size: usize,
    values: Vec<Value>,
    key: K,
    map: F,
    pool: ThreadPool,
}
impl<K, F> KeyedParallelMap<K, F>
where
    K: Fn(&Value) -> Result<String> + Send + Sync + 'static,
    F: Fn(Value) -> Result<Value> + Send + Sync + 'static,
{
    fn process(&mut self) -> Result<OperatorResult> {
        let values = std::mem::replace(&mut self.values, Vec::with_capacity(self.batch_size));
        let mut shards: Vec<Vec<(usize, Value)>> = (0..self.pool.current_num_threads())
            .map(|_| Vec::new())
            .collect();
        for (sequence, value) in values.into_iter().enumerate() {
            let key = (self.key)(&value)?;
            let shard = stable_shard(&key, shards.len());
            shards[shard].push((sequence, value));
        }
        let completed: Result<Vec<Vec<(usize, Value)>>> = self.pool.install(|| {
            shards
                .into_par_iter()
                .map(|shard| {
                    shard
                        .into_iter()
                        .map(|(sequence, value)| (self.map)(value).map(|mapped| (sequence, mapped)))
                        .collect::<Result<Vec<_>>>()
                })
                .collect()
        });
        let mut ordered = completed?.into_iter().flatten().collect::<Vec<_>>();
        ordered.sort_unstable_by_key(|(sequence, _)| *sequence);
        Ok(OperatorResult::EmitMany(
            ordered.into_iter().map(|(_, value)| value).collect(),
        ))
    }
}
impl<K, F> Operator for KeyedParallelMap<K, F>
where
    K: Fn(&Value) -> Result<String> + Send + Sync + 'static,
    F: Fn(Value) -> Result<Value> + Send + Sync + 'static,
{
    fn apply(&mut self, input: Value) -> Result<OperatorResult> {
        self.values.push(input);
        if self.values.len() >= self.batch_size {
            self.process()
        } else {
            Ok(OperatorResult::Buffered)
        }
    }
    fn finish(&mut self) -> Result<Vec<Value>> {
        if self.values.is_empty() {
            return Ok(Vec::new());
        }
        match self.process()? {
            OperatorResult::EmitMany(values) => Ok(values),
            _ => Err(anyhow!(
                "keyed parallel map violated its batch emission contract"
            )),
        }
    }
}

fn stable_shard(key: &str, shard_count: usize) -> usize {
    let hash = key.bytes().fold(0xcbf2_9ce4_8422_2325u64, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    });
    (hash % shard_count as u64) as usize
}

struct Batch {
    size: usize,
    values: Vec<Value>,
}
impl Operator for Batch {
    fn apply(&mut self, input: Value) -> Result<OperatorResult> {
        self.values.push(input);
        if self.values.len() == self.size {
            Ok(OperatorResult::Emit(Value::Array(std::mem::replace(
                &mut self.values,
                Vec::with_capacity(self.size),
            ))))
        } else {
            Ok(OperatorResult::Buffered)
        }
    }
    fn finish(&mut self) -> Result<Vec<Value>> {
        if self.values.is_empty() {
            Ok(Vec::new())
        } else {
            Ok(vec![Value::Array(std::mem::replace(
                &mut self.values,
                Vec::with_capacity(self.size),
            ))])
        }
    }
}

fn apply_from(
    operators: &mut [Box<dyn Operator>],
    start: usize,
    item: Value,
) -> Result<Vec<OperatorResult>> {
    let mut pending = vec![item];
    let mut terminal = Vec::new();
    for operator in operators.iter_mut().skip(start) {
        let mut next = Vec::new();
        for value in pending {
            match operator.apply(value)? {
                OperatorResult::Emit(value) => next.push(value),
                OperatorResult::EmitMany(values) => next.extend(values),
                OperatorResult::Drop => terminal.push(OperatorResult::Drop),
                OperatorResult::Buffered => terminal.push(OperatorResult::Buffered),
            }
        }
        pending = next;
        if pending.is_empty() {
            break;
        }
    }
    terminal.extend(pending.into_iter().map(OperatorResult::Emit));
    Ok(terminal)
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Metrics {
    pub received: u64,
    pub emitted: u64,
    pub filtered: u64,
    pub elapsed: Duration,
}

/// A non-blocking bounded channel sink. Full and disconnected states are
/// returned to the caller instead of waiting or silently dropping records.
pub struct TrySendSink {
    sender: SyncSender<Value>,
}
impl TrySendSink {
    pub fn new(sender: SyncSender<Value>) -> Self {
        Self { sender }
    }
    pub fn try_send(&self, value: Value) -> std::result::Result<(), TrySendError<Value>> {
        self.sender.try_send(value)
    }
}

/// Runtime-independent asynchronous sink contract. Implementations must
/// wake the supplied task when pending operations can make progress.
pub trait AsyncSink {
    type Error: std::fmt::Display;

    fn poll_ready(
        &mut self,
        context: &mut Context<'_>,
    ) -> Poll<std::result::Result<(), Self::Error>>;
    fn start_send(&mut self, value: Value) -> std::result::Result<(), Self::Error>;
    fn poll_flush(
        &mut self,
        context: &mut Context<'_>,
    ) -> Poll<std::result::Result<(), Self::Error>>;
}

enum AsyncMessage {
    Item(Value),
    Done(std::result::Result<Metrics, String>),
}

/// Future returned by the asynchronous dataflow adapter.
pub struct AsyncRun<S: AsyncSink + Unpin> {
    receiver: mpsc::Receiver<AsyncMessage>,
    worker: Option<thread::JoinHandle<()>>,
    sink: Option<S>,
    pending: Option<Value>,
    metrics: Option<Metrics>,
    waker: Arc<Mutex<Option<Waker>>>,
    cancelled: Arc<AtomicBool>,
}

impl<S: AsyncSink + Unpin> Drop for AsyncRun<S> {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Release);
    }
}

impl<S: AsyncSink + Unpin> Future for AsyncRun<S> {
    type Output = Result<(S, Metrics)>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if let Ok(mut slot) = this.waker.lock() {
            *slot = Some(context.waker().clone());
        }

        loop {
            if let Some(metrics) = this.metrics {
                let sink = this
                    .sink
                    .as_mut()
                    .expect("async sink is present until completion");
                match sink.poll_flush(context) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(error)) => {
                        this.cancelled.store(true, Ordering::Release);
                        return Poll::Ready(Err(anyhow!("async sink flush failed: {error}")));
                    }
                    Poll::Ready(Ok(())) => {
                        if let Some(worker) = this.worker.take() {
                            if worker.join().is_err() {
                                return Poll::Ready(Err(anyhow!("async dataflow worker panicked")));
                            }
                        }
                        let sink = this
                            .sink
                            .take()
                            .expect("async sink is present until completion");
                        return Poll::Ready(Ok((sink, metrics)));
                    }
                }
            }

            if let Some(value) = this.pending.take() {
                let sink = this
                    .sink
                    .as_mut()
                    .expect("async sink is present while running");
                match sink.poll_ready(context) {
                    Poll::Pending => {
                        this.pending = Some(value);
                        return Poll::Pending;
                    }
                    Poll::Ready(Err(error)) => {
                        this.cancelled.store(true, Ordering::Release);
                        return Poll::Ready(Err(anyhow!("async sink readiness failed: {error}")));
                    }
                    Poll::Ready(Ok(())) => {
                        if let Err(error) = sink.start_send(value) {
                            this.cancelled.store(true, Ordering::Release);
                            return Poll::Ready(Err(anyhow!(
                                "async sink rejected output: {error}"
                            )));
                        }
                    }
                }
                continue;
            }

            match this.receiver.try_recv() {
                Ok(AsyncMessage::Item(value)) => this.pending = Some(value),
                Ok(AsyncMessage::Done(Ok(metrics))) => this.metrics = Some(metrics),
                Ok(AsyncMessage::Done(Err(error))) => {
                    return Poll::Ready(Err(anyhow!("async dataflow failed: {error}")));
                }
                Err(mpsc::TryRecvError::Empty) => return Poll::Pending,
                Err(mpsc::TryRecvError::Disconnected) => {
                    return Poll::Ready(Err(anyhow!("async dataflow worker disconnected")));
                }
            }
        }
    }
}

pub struct Dataflow {
    capacity: usize,
    operators: Vec<Box<dyn Operator>>,
}
impl Dataflow {
    pub fn new(capacity: usize) -> Result<Self> {
        if capacity == 0 {
            return Err(anyhow!("queue capacity must be greater than zero"));
        }
        Ok(Self {
            capacity,
            operators: Vec::new(),
        })
    }
    pub fn map<F: FnMut(Value) -> Result<Value> + Send + 'static>(mut self, f: F) -> Self {
        self.operators.push(Box::new(Map(f)));
        self
    }
    pub fn filter<F: FnMut(&Value) -> Result<bool> + Send + 'static>(mut self, f: F) -> Self {
        self.operators.push(Box::new(Filter(f)));
        self
    }
    /// Reduces the stream to one value using a stateful accumulator.
    /// Empty streams emit no value.
    pub fn fold<F>(mut self, initial: Value, fold: F) -> Self
    where
        F: FnMut(Value, Value) -> Result<Value> + Send + 'static,
    {
        self.operators.push(Box::new(Fold {
            accumulator: initial,
            fold,
            seen: false,
        }));
        self
    }
    /// Maps records concurrently in bounded batches while preserving input order.
    /// Completed batches are emitted as individual records, not as JSON arrays.
    pub fn parallel_map<F>(mut self, workers: usize, batch_size: usize, map: F) -> Result<Self>
    where
        F: Fn(Value) -> Result<Value> + Send + Sync + 'static,
    {
        if workers == 0 || workers > MAX_PARALLEL_WORKERS {
            return Err(anyhow!(
                "parallel worker count must be in 1..={MAX_PARALLEL_WORKERS}"
            ));
        }
        if batch_size == 0 || batch_size > MAX_BATCH_RECORDS {
            return Err(anyhow!(
                "parallel batch size must be in 1..={MAX_BATCH_RECORDS}"
            ));
        }
        let pool = ThreadPoolBuilder::new()
            .num_threads(workers)
            .build()
            .map_err(|error| anyhow!("building parallel worker pool: {error}"))?;
        self.operators.push(Box::new(ParallelMap {
            batch_size,
            values: Vec::with_capacity(batch_size),
            map,
            pool,
        }));
        Ok(self)
    }
    /// Partitions records by a stable key hash and processes each shard serially.
    /// Different shards execute concurrently; order is preserved within every key
    /// and the stage restores input order before forwarding the batch.
    pub fn keyed_parallel_map<K, F>(
        mut self,
        workers: usize,
        batch_size: usize,
        key: K,
        map: F,
    ) -> Result<Self>
    where
        K: Fn(&Value) -> Result<String> + Send + Sync + 'static,
        F: Fn(Value) -> Result<Value> + Send + Sync + 'static,
    {
        if workers == 0 || workers > MAX_PARALLEL_WORKERS {
            return Err(anyhow!(
                "keyed parallel worker count must be in 1..={MAX_PARALLEL_WORKERS}"
            ));
        }
        if batch_size == 0 || batch_size > MAX_BATCH_RECORDS {
            return Err(anyhow!(
                "keyed parallel batch size must be in 1..={MAX_BATCH_RECORDS}"
            ));
        }
        let pool = ThreadPoolBuilder::new()
            .num_threads(workers)
            .build()
            .map_err(|error| anyhow!("building keyed worker pool: {error}"))?;
        self.operators.push(Box::new(KeyedParallelMap {
            batch_size,
            values: Vec::with_capacity(batch_size),
            key,
            map,
            pool,
        }));
        Ok(self)
    }

    /// Groups records into fixed-size JSON arrays. The final partial batch is
    /// emitted when the input stream closes.
    pub fn batch(mut self, size: usize) -> Result<Self> {
        if size == 0 || size > MAX_BATCH_RECORDS {
            return Err(anyhow!("batch size must be in 1..={MAX_BATCH_RECORDS}"));
        }
        self.operators.push(Box::new(Batch {
            size,
            values: Vec::with_capacity(size),
        }));
        Ok(self)
    }
    /// Streams records through the graph and invokes emit as each output is ready.
    /// Both queues are bounded; a slow emitter backpressures the worker and producer.
    pub fn run<I, E>(self, input: I, mut emit: E) -> Result<Metrics>
    where
        I: IntoIterator<Item = Result<Value>> + Send + 'static,
        I::IntoIter: Send + 'static,
        E: FnMut(Value) -> Result<()>,
    {
        let started = Instant::now();
        let (input_tx, input_rx) = mpsc::sync_channel::<Result<Value, String>>(self.capacity);
        let (output_tx, output_rx) =
            mpsc::sync_channel::<Result<OperatorResult, String>>(self.capacity);
        let producer = thread::Builder::new()
            .name("stratum-ingress".into())
            .spawn(move || {
                let mut sent = 0u64;
                for item in input {
                    let item = match item {
                        Ok(value) => value,
                        Err(error) => {
                            let message = format!("input error after {sent} records: {error:#}");
                            let _ = input_tx.send(Err(message.clone()));
                            return Err(message);
                        }
                    };
                    input_tx
                        .send(Ok(item))
                        .map_err(|_| format!("worker stopped after {sent} records"))?;
                    sent = sent
                        .checked_add(1)
                        .ok_or_else(|| "input record counter overflow".to_string())?;
                }
                Ok::<u64, String>(sent)
            })?;
        let worker = thread::Builder::new()
            .name("stratum-dataflow".into())
            .spawn(move || {
                let mut operators = self.operators;
                while let Ok(message) = input_rx.recv() {
                    let item = match message {
                        Ok(value) => value,
                        Err(error) => {
                            let _ = output_tx.send(Err(error));
                            return;
                        }
                    };
                    match apply_from(&mut operators, 0, item) {
                        Ok(results) => {
                            for result in results {
                                if output_tx.send(Ok(result)).is_err() {
                                    return;
                                }
                            }
                        }
                        Err(error) => {
                            let _ = output_tx.send(Err(format!("{error:#}")));
                            return;
                        }
                    }
                }

                // Flush operators in graph order. Output from an upstream flush
                // traverses every downstream operator before that operator flushes.
                for index in 0..operators.len() {
                    let flushed = match operators[index].finish() {
                        Ok(values) => values,
                        Err(error) => {
                            let _ = output_tx.send(Err(format!("{error:#}")));
                            return;
                        }
                    };
                    for value in flushed {
                        match apply_from(&mut operators, index + 1, value) {
                            Ok(results) => {
                                for result in results {
                                    if output_tx.send(Ok(result)).is_err() {
                                        return;
                                    }
                                }
                            }
                            Err(error) => {
                                let _ = output_tx.send(Err(format!("{error:#}")));
                                return;
                            }
                        }
                    }
                }
            })?;

        let mut emitted = 0u64;
        let mut filtered = 0u64;
        let mut callback_error = None;
        let mut stream_error = None;
        for result in output_rx {
            match result {
                Ok(OperatorResult::Emit(value)) => {
                    if callback_error.is_none() {
                        if let Err(error) = emit(value) {
                            callback_error = Some(error);
                        } else {
                            emitted = emitted.saturating_add(1);
                        }
                    }
                }
                Ok(OperatorResult::Drop) => filtered = filtered.saturating_add(1),
                Ok(OperatorResult::Buffered) => {}
                Ok(OperatorResult::EmitMany(values)) => {
                    for value in values {
                        if callback_error.is_none() {
                            if let Err(error) = emit(value) {
                                callback_error = Some(error);
                            } else {
                                emitted = emitted.saturating_add(1);
                            }
                        }
                    }
                }
                Err(error) => stream_error = Some(error),
            }
        }
        worker
            .join()
            .map_err(|_| anyhow!("dataflow worker panicked"))?;
        let producer_result = producer
            .join()
            .map_err(|_| anyhow!("ingress thread panicked"))?;
        if let Some(error) = stream_error {
            return Err(anyhow!("dataflow failed: {error}"));
        }
        let received =
            producer_result.map_err(|error| anyhow!("input delivery failed: {error}"))?;
        if let Some(error) = callback_error {
            return Err(anyhow!("output callback failed: {error:#}"));
        }
        Ok(Metrics {
            received,
            emitted,
            filtered,
            elapsed: started.elapsed(),
        })
    }

    /// Runs the dataflow against an asynchronous sink without requiring a
    /// particular executor or async runtime. The bounded bridge applies
    /// backpressure while the sink is pending.
    pub fn run_async<I, S>(self, input: I, sink: S) -> Result<AsyncRun<S>>
    where
        I: IntoIterator<Item = Result<Value>> + Send + 'static,
        I::IntoIter: Send + 'static,
        S: AsyncSink + Unpin,
    {
        let (sender, receiver) = mpsc::sync_channel(self.capacity);
        let completion_sender = sender.clone();
        let waker = Arc::new(Mutex::new(None::<Waker>));
        let worker_waker = Arc::clone(&waker);
        let completion_waker = Arc::clone(&waker);
        let cancelled = Arc::new(AtomicBool::new(false));
        let worker_cancelled = Arc::clone(&cancelled);
        let worker = thread::Builder::new()
            .name("stratum-async-bridge".into())
            .spawn(move || {
                let iterator_cancelled = Arc::clone(&worker_cancelled);
                let mut iterator = input.into_iter();
                let cancellable_input = std::iter::from_fn(move || {
                    if iterator_cancelled.load(Ordering::Acquire) {
                        None
                    } else {
                        iterator.next()
                    }
                });
                let result = self
                    .run(cancellable_input, move |value| {
                        let mut message = AsyncMessage::Item(value);
                        loop {
                            if worker_cancelled.load(Ordering::Acquire) {
                                return Err(anyhow!("async dataflow was cancelled"));
                            }
                            match sender.try_send(message) {
                                Ok(()) => break,
                                Err(TrySendError::Full(returned)) => {
                                    message = returned;
                                    thread::yield_now();
                                }
                                Err(TrySendError::Disconnected(_)) => {
                                    return Err(anyhow!("async sink receiver was dropped"));
                                }
                            }
                        }
                        if let Ok(slot) = worker_waker.lock() {
                            if let Some(waker) = slot.as_ref() {
                                waker.wake_by_ref();
                            }
                        }
                        Ok(())
                    })
                    .map_err(|error| format!("{error:#}"));
                let _ = completion_sender.send(AsyncMessage::Done(result));
                // A final wake publishes completion even when no more items exist.
                if let Ok(slot) = completion_waker.lock() {
                    if let Some(waker) = slot.as_ref() {
                        waker.wake_by_ref();
                    }
                }
            })?;
        Ok(AsyncRun {
            receiver,
            worker: Some(worker),
            sink: Some(sink),
            pending: None,
            metrics: None,
            waker,
            cancelled,
        })
    }

    /// Runs into a bounded channel without blocking the sink callback.
    /// A full or disconnected channel aborts the run with an explicit error.
    pub fn run_try_send<I>(self, input: I, sink: TrySendSink) -> Result<Metrics>
    where
        I: IntoIterator<Item = Result<Value>> + Send + 'static,
        I::IntoIter: Send + 'static,
    {
        self.run(input, move |value| {
            sink.try_send(value)
                .map_err(|error| anyhow!("non-blocking sink rejected output: {error:?}"))
        })
    }

    /// Convenience collector. Use run() when output must remain streaming.
    pub fn execute<I>(self, input: I) -> Result<(Vec<Value>, Metrics)>
    where
        I: IntoIterator<Item = Value> + Send + 'static,
        I::IntoIter: Send + 'static,
    {
        let mut values = Vec::new();
        let metrics = self.run(input.into_iter().map(Ok), |value| {
            values.push(value);
            Ok(())
        })?;
        Ok((values, metrics))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    struct TestWake(thread::Thread);

    impl std::task::Wake for TestWake {
        fn wake(self: std::sync::Arc<Self>) {
            self.0.unpark();
        }

        fn wake_by_ref(self: &std::sync::Arc<Self>) {
            self.0.unpark();
        }
    }

    struct RecordingSink {
        values: Vec<Value>,
        pending_once: bool,
    }

    impl AsyncSink for RecordingSink {
        type Error = std::convert::Infallible;

        fn poll_ready(
            &mut self,
            context: &mut Context<'_>,
        ) -> Poll<std::result::Result<(), Self::Error>> {
            if self.pending_once {
                self.pending_once = false;
                context.waker().wake_by_ref();
                Poll::Pending
            } else {
                Poll::Ready(Ok(()))
            }
        }

        fn start_send(&mut self, value: Value) -> std::result::Result<(), Self::Error> {
            self.values.push(value);
            Ok(())
        }

        fn poll_flush(
            &mut self,
            _context: &mut Context<'_>,
        ) -> Poll<std::result::Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
    }

    #[test]
    fn async_sink_streams_records_and_observes_backpressure() {
        let sink = RecordingSink {
            values: Vec::new(),
            pending_once: true,
        };
        let input = vec![Ok(json!(1)), Ok(json!(2)), Ok(json!(3))];
        let mut future = std::pin::pin!(Dataflow::new(1)
            .unwrap()
            .map(|value| Ok(json!(value.as_i64().unwrap() * 2)))
            .run_async(input, sink)
            .unwrap(),);
        let waker = std::task::Waker::from(std::sync::Arc::new(TestWake(thread::current())));
        let mut context = Context::from_waker(&waker);
        let (sink, metrics) = loop {
            match future.as_mut().poll(&mut context) {
                Poll::Ready(result) => break result.unwrap(),
                Poll::Pending => thread::park_timeout(Duration::from_millis(100)),
            }
        };
        assert_eq!(sink.values, vec![json!(2), json!(4), json!(6)]);
        assert_eq!(metrics.received, 3);
        assert_eq!(metrics.emitted, 3);
    }

    #[test]
    fn dropping_async_run_cancels_an_unbounded_input_stream() {
        use std::sync::atomic::AtomicUsize;
        let produced = Arc::new(AtomicUsize::new(0));
        let producer_count = Arc::clone(&produced);
        let input = std::iter::repeat_with(move || {
            producer_count.fetch_add(1, Ordering::Relaxed);
            Ok(json!(1))
        });
        let sink = RecordingSink {
            values: Vec::new(),
            pending_once: false,
        };
        let mut future = Box::pin(Dataflow::new(2).unwrap().run_async(input, sink).unwrap());
        let waker = std::task::Waker::from(Arc::new(TestWake(thread::current())));
        let mut context = Context::from_waker(&waker);
        let _ = future.as_mut().poll(&mut context);
        thread::sleep(Duration::from_millis(20));
        drop(future);
        thread::sleep(Duration::from_millis(50));
        let stopped_at = produced.load(Ordering::Relaxed);
        thread::sleep(Duration::from_millis(50));
        assert_eq!(produced.load(Ordering::Relaxed), stopped_at);
    }

    #[test]
    fn zero_capacity_is_rejected() {
        assert!(Dataflow::new(0).is_err());
    }
    #[test]
    fn fold_reduces_stream_to_one_value() {
        let (out, metrics) = Dataflow::new(2)
            .unwrap()
            .fold(json!(0), |acc, value| {
                Ok(json!(acc.as_i64().unwrap() + value.as_i64().unwrap()))
            })
            .execute(vec![json!(2), json!(3), json!(5)])
            .unwrap();
        assert_eq!(out, vec![json!(10)]);
        assert_eq!(
            (metrics.received, metrics.emitted, metrics.filtered),
            (3, 1, 0)
        );
    }
    #[test]
    fn fold_propagates_accumulator_errors() {
        let result = Dataflow::new(1)
            .unwrap()
            .fold(json!(0), |_, value| {
                if value == json!("bad") {
                    Err(anyhow!("fold rejected input"))
                } else {
                    Ok(value)
                }
            })
            .execute(vec![json!(1), json!("bad")]);
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("fold rejected input"));
    }

    #[test]
    fn fold_propagates_accumulator_errors_without_emitting_partial_state() {
        let result = Dataflow::new(1)
            .unwrap()
            .fold(json!(0), |acc, value| {
                if value == json!(2) {
                    Err(anyhow!("fold rejected value"))
                } else {
                    Ok(json!(acc.as_i64().unwrap() + value.as_i64().unwrap()))
                }
            })
            .execute(vec![json!(1), json!(2), json!(3)]);
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("fold rejected value"));
    }

    #[test]
    fn batch_exact_multiple_does_not_emit_empty_tail() {
        let (output, metrics) = Dataflow::new(1)
            .unwrap()
            .batch(2)
            .unwrap()
            .execute(vec![json!(1), json!(2), json!(3), json!(4)])
            .unwrap();
        assert_eq!(output, vec![json!([1, 2]), json!([3, 4])]);
        assert_eq!(metrics.emitted, 2);
    }

    #[test]
    fn keyed_parallel_map_propagates_key_extraction_errors() {
        let result = Dataflow::new(1)
            .unwrap()
            .keyed_parallel_map(2, 2, |_| Err(anyhow!("missing partition key")), Ok)
            .unwrap()
            .execute(vec![json!({"value": 1}), json!({"value": 2})]);
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("missing partition key"));
    }

    #[test]
    fn keyed_parallel_map_propagates_worker_errors() {
        let result = Dataflow::new(1)
            .unwrap()
            .keyed_parallel_map(
                2,
                2,
                |value| Ok(value["key"].as_str().unwrap_or_default().to_owned()),
                |value| {
                    if value["fail"] == true {
                        Err(anyhow!("keyed worker failed"))
                    } else {
                        Ok(value)
                    }
                },
            )
            .unwrap()
            .execute(vec![
                json!({"key":"a","fail":false}),
                json!({"key":"b","fail":true}),
            ]);
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("keyed worker failed"));
    }

    #[test]
    fn fold_emits_nothing_for_empty_input() {
        let (out, _) = Dataflow::new(1)
            .unwrap()
            .fold(json!(0), |acc, value| {
                Ok(json!(acc.as_i64().unwrap() + value.as_i64().unwrap()))
            })
            .execute(Vec::new())
            .unwrap();
        assert!(out.is_empty());
    }

    #[test]
    fn downstream_filter_keeps_all_parallel_outputs_accounted_for() {
        let (out, metrics) = Dataflow::new(2)
            .unwrap()
            .parallel_map(2, 3, Ok)
            .unwrap()
            .filter(|value| Ok(value.as_i64().unwrap_or_default() % 2 == 0))
            .execute(vec![json!(1), json!(2), json!(3), json!(4), json!(5)])
            .unwrap();
        assert_eq!(out, vec![json!(2), json!(4)]);
        assert_eq!(metrics.emitted, 2);
        assert_eq!(metrics.filtered, 3);
    }
    #[test]
    fn parallel_map_executes_batch_concurrently() {
        use std::sync::{Arc, Barrier};
        let barrier = Arc::new(Barrier::new(3));
        let gate = Arc::clone(&barrier);
        let (out, _) = Dataflow::new(2)
            .unwrap()
            .parallel_map(3, 3, move |value| {
                let _ = gate.wait();
                Ok(value)
            })
            .unwrap()
            .execute(vec![json!(1), json!(2), json!(3)])
            .unwrap();
        assert_eq!(out, vec![json!(1), json!(2), json!(3)]);
    }
    #[test]
    fn parallel_map_preserves_order_and_emits_individual_records() {
        let (out, metrics) = Dataflow::new(2)
            .unwrap()
            .parallel_map(3, 2, |value| {
                let number = value.as_i64().ok_or_else(|| anyhow!("expected integer"))?;
                Ok(json!(number * 10))
            })
            .unwrap()
            .execute(vec![json!(1), json!(2), json!(3), json!(4), json!(5)])
            .unwrap();
        assert_eq!(
            out,
            vec![json!(10), json!(20), json!(30), json!(40), json!(50)]
        );
        assert_eq!((metrics.received, metrics.emitted), (5, 5));
    }
    #[test]
    fn parallel_map_propagates_worker_errors() {
        let result = Dataflow::new(1)
            .unwrap()
            .parallel_map(2, 3, |value| {
                if value == json!(2) {
                    Err(anyhow!("parallel transform rejected input"))
                } else {
                    Ok(value)
                }
            })
            .unwrap()
            .execute(vec![json!(1), json!(2), json!(3)]);
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("parallel transform rejected input"));
    }

    #[test]
    fn keyed_parallel_map_runs_distinct_shards_concurrently() {
        use std::sync::{Arc, Barrier};
        let workers = 2;
        let first = "partition-a".to_string();
        let second = (0..100)
            .map(|index| format!("partition-{index}"))
            .find(|candidate| stable_shard(candidate, workers) != stable_shard(&first, workers))
            .unwrap();
        let barrier = Arc::new(Barrier::new(workers));
        let gate = Arc::clone(&barrier);
        let input = vec![json!({"key":first}), json!({"key":second})];
        let (output, _) = Dataflow::new(1)
            .unwrap()
            .keyed_parallel_map(
                workers,
                2,
                |value| Ok(value["key"].as_str().unwrap().to_owned()),
                move |value| {
                    gate.wait();
                    Ok(value)
                },
            )
            .unwrap()
            .execute(input)
            .unwrap();
        assert_eq!(output.len(), 2);
    }

    #[test]
    fn parallel_map_rejects_zero_workers_and_batch_size() {
        assert!(Dataflow::new(1).unwrap().parallel_map(0, 2, Ok).is_err());
        assert!(Dataflow::new(1).unwrap().parallel_map(2, 0, Ok).is_err());
    }
    #[test]
    fn keyed_parallel_map_preserves_order_for_each_key() {
        let input = vec![
            json!({"key":"a","seq":0}),
            json!({"key":"b","seq":1}),
            json!({"key":"a","seq":2}),
            json!({"key":"b","seq":3}),
            json!({"key":"a","seq":4}),
            json!({"key":"c","seq":5}),
        ];
        let (output, _) = Dataflow::new(2)
            .unwrap()
            .keyed_parallel_map(
                3,
                4,
                |value| Ok(value["key"].as_str().unwrap().to_owned()),
                |value| Ok(json!({"key":value["key"],"seq":value["seq"],"done":true})),
            )
            .unwrap()
            .execute(input)
            .unwrap();
        let a = output
            .iter()
            .filter(|value| value["key"] == "a")
            .map(|value| value["seq"].as_i64().unwrap())
            .collect::<Vec<_>>();
        let b = output
            .iter()
            .filter(|value| value["key"] == "b")
            .map(|value| value["seq"].as_i64().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(a, vec![0, 2, 4]);
        assert_eq!(b, vec![1, 3]);
    }

    #[test]
    fn keyed_parallel_map_flushes_partial_final_batch() {
        let (output, _) = Dataflow::new(1)
            .unwrap()
            .keyed_parallel_map(
                2,
                8,
                |value| Ok(value["key"].as_str().unwrap().to_owned()),
                Ok,
            )
            .unwrap()
            .execute(vec![json!({"key":"x","n":1}), json!({"key":"x","n":2})])
            .unwrap();
        assert_eq!(output.len(), 2);
    }

    #[test]
    fn keyed_parallel_map_rejects_invalid_limits() {
        let flow = Dataflow::new(1).unwrap();
        assert!(flow
            .keyed_parallel_map(0, 1, |_| Ok("k".into()), Ok)
            .is_err());
        let flow = Dataflow::new(1).unwrap();
        assert!(flow
            .keyed_parallel_map(1, 0, |_| Ok("k".into()), Ok)
            .is_err());
    }

    #[test]
    fn oversized_parallel_resources_are_rejected() {
        assert!(Dataflow::new(1)
            .unwrap()
            .parallel_map(MAX_PARALLEL_WORKERS + 1, 1, Ok)
            .is_err());
        assert!(Dataflow::new(1)
            .unwrap()
            .parallel_map(1, MAX_BATCH_RECORDS + 1, Ok)
            .is_err());
    }
    #[test]
    fn oversized_batch_is_rejected() {
        assert!(Dataflow::new(1)
            .unwrap()
            .batch(MAX_BATCH_RECORDS + 1)
            .is_err());
    }
    #[test]
    fn zero_batch_size_is_rejected() {
        assert!(Dataflow::new(1).unwrap().batch(0).is_err());
    }
    #[test]
    fn batch_emits_full_and_final_partial_batches() {
        let (out, metrics) = Dataflow::new(2)
            .unwrap()
            .batch(2)
            .unwrap()
            .execute(vec![json!(1), json!(2), json!(3), json!(4), json!(5)])
            .unwrap();
        assert_eq!(out, vec![json!([1, 2]), json!([3, 4]), json!([5])]);
        assert_eq!(
            (metrics.received, metrics.emitted, metrics.filtered),
            (5, 3, 0)
        );
    }
    #[test]
    fn batch_output_flows_through_downstream_operators() {
        let (out, _) = Dataflow::new(1)
            .unwrap()
            .batch(2)
            .unwrap()
            .map(|value| Ok(json!({"batch": value})))
            .execute(vec![json!(7), json!(8), json!(9)])
            .unwrap();
        assert_eq!(out, vec![json!({"batch": [7, 8]}), json!({"batch": [9]})]);
    }
    #[test]
    fn map_then_filter_preserves_order() {
        let flow = Dataflow::new(2)
            .unwrap()
            .map(|mut v| {
                let n = v["n"].as_i64().ok_or_else(|| anyhow!("missing n"))?;
                v["n"] = json!(n * 2);
                Ok(v)
            })
            .filter(|v| Ok(v["n"].as_i64().unwrap_or_default() >= 4));
        let (out, m) = flow
            .execute(vec![json!({"n":1}), json!({"n":2}), json!({"n":3})])
            .unwrap();
        assert_eq!(out, vec![json!({"n":4}), json!({"n":6})]);
        assert_eq!((m.received, m.emitted, m.filtered), (3, 2, 1));
    }
    #[test]
    fn operator_errors_propagate() {
        let flow = Dataflow::new(1)
            .unwrap()
            .map(|_| Err(anyhow!("operator failure")));
        assert!(flow.execute(vec![json!(1)]).is_err());
    }
    #[test]
    fn run_emits_incrementally_and_counts_records() {
        let mut seen = Vec::new();
        let metrics = Dataflow::new(1)
            .unwrap()
            .map(|mut value| {
                value["done"] = json!(true);
                Ok(value)
            })
            .run(vec![Ok(json!({"id":1})), Ok(json!({"id":2}))], |value| {
                seen.push(value);
                Ok(())
            })
            .unwrap();
        assert_eq!(seen.len(), 2);
        assert_eq!(
            (metrics.received, metrics.emitted, metrics.filtered),
            (2, 2, 0)
        );
    }
    #[test]
    fn run_propagates_input_errors() {
        let input = vec![Ok(json!(1)), Err(anyhow!("bad input record"))];
        let result = Dataflow::new(1).unwrap().run(input, |_| Ok(()));
        assert!(result.unwrap_err().to_string().contains("bad input record"));
    }
    #[test]
    fn input_error_does_not_flush_partial_batch() {
        let input = vec![Ok(json!(1)), Err(anyhow!("malformed record"))];
        let mut emitted = Vec::new();
        let result = Dataflow::new(1)
            .unwrap()
            .batch(2)
            .unwrap()
            .run(input, |value| {
                emitted.push(value);
                Ok(())
            });
        assert!(result.is_err());
        assert!(emitted.is_empty());
    }
    #[test]
    fn run_propagates_output_errors() {
        let result = Dataflow::new(1)
            .unwrap()
            .run(vec![Ok(json!(1))], |_| Err(anyhow!("sink unavailable")));
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("output callback failed"));
    }
    #[test]
    fn nonblocking_sink_delivers_all_records_when_capacity_is_sufficient() {
        let (sender, receiver) = mpsc::sync_channel(3);
        let metrics = Dataflow::new(2)
            .unwrap()
            .map(|mut value| {
                value["processed"] = json!(true);
                Ok(value)
            })
            .run_try_send(
                vec![
                    Ok(json!({"id": 1})),
                    Ok(json!({"id": 2})),
                    Ok(json!({"id": 3})),
                ],
                TrySendSink::new(sender),
            )
            .unwrap();

        let output = receiver.try_iter().collect::<Vec<_>>();
        assert_eq!(
            output,
            vec![
                json!({"id": 1, "processed": true}),
                json!({"id": 2, "processed": true}),
                json!({"id": 3, "processed": true}),
            ]
        );
        assert_eq!(metrics.received, 3);
        assert_eq!(metrics.emitted, 3);
        assert_eq!(metrics.filtered, 0);
    }

    #[test]
    fn nonblocking_sink_reports_full_channel_without_waiting() {
        let (sender, _receiver) = mpsc::sync_channel(1);
        sender.try_send(json!("occupied")).unwrap();
        let sink = TrySendSink::new(sender);
        let result = Dataflow::new(1)
            .unwrap()
            .run_try_send(vec![Ok(json!(1))], sink);
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("non-blocking sink rejected output"));
    }

    #[test]
    fn nonblocking_sink_reports_disconnected_receiver() {
        let (sender, receiver) = mpsc::sync_channel(1);
        drop(receiver);
        let sink = TrySendSink::new(sender);
        assert!(sink.try_send(json!(1)).is_err());
    }

    #[test]
    fn parallel_map_preserves_order_across_worker_and_batch_boundaries() {
        let input = (0..257).map(|value| json!(value)).collect::<Vec<_>>();
        let expected = (0..257).map(|value| json!(value * 3)).collect::<Vec<_>>();
        for workers in [1, 2, 4, 8] {
            for batch_size in [1, 2, 7, 32, 128] {
                let (output, metrics) = Dataflow::new(3)
                    .unwrap()
                    .parallel_map(workers, batch_size, |value| {
                        Ok(json!(value.as_i64().unwrap() * 3))
                    })
                    .unwrap()
                    .execute(input.clone())
                    .unwrap();
                assert_eq!(output, expected, "workers={workers}, batch={batch_size}");
                assert_eq!(metrics.received, 257);
                assert_eq!(metrics.emitted, 257);
            }
        }
    }

    #[test]
    fn tumbling_batches_cover_each_input_once_for_all_small_batch_sizes() {
        let input = (0..53).map(|value| json!(value)).collect::<Vec<_>>();
        for size in 1..=17 {
            let (batches, metrics) = Dataflow::new(2)
                .unwrap()
                .batch(size)
                .unwrap()
                .execute(input.clone())
                .unwrap();
            let flattened = batches
                .iter()
                .flat_map(|batch| batch.as_array().unwrap().iter().cloned())
                .collect::<Vec<_>>();
            assert_eq!(flattened, input, "batch size={size}");
            assert_eq!(metrics.received, 53);
            assert_eq!(metrics.emitted, batches.len() as u64);
            assert!(batches.iter().all(|batch| {
                let length = batch.as_array().unwrap().len();
                length > 0 && length <= size
            }));
        }
    }

    #[test]
    fn fold_matches_reference_sum_for_deterministic_adversarial_values() {
        let values = (0..4096)
            .map(|index| ((index * 7919) % 2001) as i64 - 1000)
            .collect::<Vec<_>>();
        let expected: i64 = values.iter().sum();
        let input = values
            .iter()
            .copied()
            .map(|value| json!(value))
            .collect::<Vec<_>>();
        let (output, metrics) = Dataflow::new(7)
            .unwrap()
            .fold(json!(0), |acc, value| {
                let current = acc.as_i64().ok_or_else(|| anyhow!("invalid accumulator"))?;
                let next = value.as_i64().ok_or_else(|| anyhow!("invalid input"))?;
                current
                    .checked_add(next)
                    .map(|sum| json!(sum))
                    .ok_or_else(|| anyhow!("sum overflow"))
            })
            .execute(input)
            .unwrap();
        assert_eq!(output, vec![json!(expected)]);
        assert_eq!(metrics.received, 4096);
        assert_eq!(metrics.emitted, 1);
    }

    #[test]
    fn callback_failure_under_backpressure_returns_without_deadlock() {
        let input = (0..20_000)
            .map(|value| Ok(json!(value)))
            .collect::<Vec<_>>();
        let result = Dataflow::new(1)
            .unwrap()
            .run(input, |_| Err(anyhow!("sink closed")));
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("output callback failed"));
    }

    #[test]
    fn empty_input_is_valid() {
        let (out, m) = Dataflow::new(1).unwrap().execute(Vec::new()).unwrap();
        assert!(out.is_empty());
        assert_eq!(m.received, 0);
    }
}
