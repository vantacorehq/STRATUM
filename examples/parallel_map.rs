use anyhow::{Context, Result};
use serde_json::{json, Value};
use std::time::Instant;
use stratum::Dataflow;

fn transform(value: Value) -> Result<Value> {
    let input = value.as_u64().context("expected unsigned integer")?;
    let mut digest = input ^ 0x9e37_79b9_7f4a_7c15;
    for _ in 0..4_096 {
        digest ^= digest << 13;
        digest ^= digest >> 7;
        digest ^= digest << 17;
    }
    Ok(json!({"input": input, "digest": digest}))
}

fn main() -> Result<()> {
    let input = (0..4_096).map(|value| json!(value)).collect::<Vec<_>>();
    let started = Instant::now();
    let (output, metrics) = Dataflow::new(128)?
        .parallel_map(4, 64, transform)?
        .execute(input)?;
    println!(
        "records={} workers=4 batch=64 runtime_us={} wall_us={}",
        output.len(),
        metrics.elapsed.as_micros(),
        started.elapsed().as_micros()
    );
    Ok(())
}
