use anyhow::Result;
use serde_json::{json, Value};
use std::{
    convert::Infallible,
    future::Future,
    sync::{mpsc, Arc},
    task::{Context, Poll, Wake, Waker},
    thread,
    time::{Duration, Instant},
};
use stratum::{AsyncSink, Dataflow, TrySendSink};

const RECORDS: usize = 8_192;
const TRIALS: usize = 101;

fn workload(value: Value) -> Result<Value> {
    let number = value["value"].as_u64().unwrap_or_default();
    let mut state = number ^ 0x9e37_79b9_7f4a_7c15;
    for _ in 0..256 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
    }
    Ok(json!({"value": number, "digest": state}))
}

fn percentile(samples: &mut [Duration], percentile: usize) -> Duration {
    samples.sort_unstable();
    let index = ((samples.len() - 1) * percentile).div_ceil(100);
    samples[index]
}

fn measure<F>(name: &str, mut run: F) -> Result<()>
where
    F: FnMut() -> Result<usize>,
{
    for _ in 0..5 {
        let completed = run()?;
        anyhow::ensure!(
            completed == RECORDS,
            "{name} warmup emitted {completed} records, expected {RECORDS}"
        );
    }
    let mut samples = Vec::with_capacity(TRIALS);
    let started = Instant::now();
    for _ in 0..TRIALS {
        let trial = Instant::now();
        let completed = run()?;
        anyhow::ensure!(
            completed == RECORDS,
            "{name} emitted {completed} records, expected {RECORDS}"
        );
        samples.push(trial.elapsed());
    }
    let total = started.elapsed();
    let mut sorted = samples.clone();
    let p50 = percentile(&mut sorted, 50);
    let p99 = percentile(&mut sorted, 99);
    let throughput = (RECORDS * TRIALS) as f64 / total.as_secs_f64();
    println!(
        "{name}: records={} trials={} throughput={throughput:.0} records/s p50={:.3} ms p99={:.3} ms",
        RECORDS,
        TRIALS,
        p50.as_secs_f64() * 1_000.0,
        p99.as_secs_f64() * 1_000.0,
    );
    Ok(())
}

fn input() -> Vec<Value> {
    (0..RECORDS)
        .map(|value| json!({"key": format!("key-{}", value % 64), "value": value}))
        .collect()
}

struct CountSink {
    count: usize,
}

impl AsyncSink for CountSink {
    type Error = Infallible;

    fn poll_ready(
        &mut self,
        _context: &mut Context<'_>,
    ) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn start_send(&mut self, _value: Value) -> std::result::Result<(), Self::Error> {
        self.count += 1;
        Ok(())
    }

    fn poll_flush(
        &mut self,
        _context: &mut Context<'_>,
    ) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
}

struct ThreadWake(thread::Thread);

impl Wake for ThreadWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

fn block_on<F: Future>(future: F) -> F::Output {
    let waker = Waker::from(Arc::new(ThreadWake(thread::current())));
    let mut context = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(output) => return output,
            Poll::Pending => thread::park_timeout(Duration::from_millis(100)),
        }
    }
}

fn main() -> Result<()> {
    let profile = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };
    println!("STRATUM benchmark; profile={profile}; records={RECORDS}; trials={TRIALS}");
    measure("std-iterator-map", || {
        let output = input()
            .into_iter()
            .map(workload)
            .collect::<Result<Vec<_>>>()?;
        Ok(output.len())
    })?;
    measure("serial-map", || {
        let (output, _) = Dataflow::new(256)?.map(workload).execute(input())?;
        Ok(output.len())
    })?;
    measure("parallel-map-4", || {
        let (output, _) = Dataflow::new(256)?
            .parallel_map(4, 256, workload)?
            .execute(input())?;
        Ok(output.len())
    })?;
    measure("keyed-parallel-map-4", || {
        let (output, _) = Dataflow::new(256)?
            .keyed_parallel_map(
                4,
                256,
                |value| Ok(value["key"].as_str().unwrap_or_default().to_owned()),
                workload,
            )?
            .execute(input())?;
        Ok(output.len())
    })?;
    measure("async-sink-map", || {
        let sink = CountSink { count: 0 };
        let future = Dataflow::new(256)?
            .map(workload)
            .run_async(input().into_iter().map(Ok), sink)?;
        let (sink, _) = block_on(future)?;
        Ok(sink.count)
    })?;
    measure("try-send-sink-map", || {
        let (sender, receiver) = mpsc::sync_channel(RECORDS);
        let metrics = Dataflow::new(RECORDS)?
            .map(workload)
            .run_try_send(input().into_iter().map(Ok), TrySendSink::new(sender))?;
        anyhow::ensure!(
            metrics.received == RECORDS as u64 && metrics.emitted == RECORDS as u64,
            "try-send sink metrics do not account for every record"
        );
        Ok(receiver.into_iter().count())
    })?;
    Ok(())
}
