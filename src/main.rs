use anyhow::{Context, Result};
use clap::Parser;
use serde_json::Value;
use std::io::{self, BufRead, Write};
use stratum::Dataflow;

#[derive(Debug, Parser)]
#[command(name = "stratum", version, about = "Bounded JSONL dataflow runner")]
struct Args {
    #[arg(long, default_value_t = 256)]
    capacity: usize,
}
fn main() -> Result<()> {
    let args = Args::parse();
    let stdin = io::stdin();
    let mut input = Vec::new();
    for (index, line) in stdin.lock().lines().enumerate() {
        let line = line.with_context(|| format!("reading input line {}", index + 1))?;
        if line.trim().is_empty() { continue; }
        input.push(serde_json::from_str::<Value>(&line)
            .with_context(|| format!("parsing JSON on line {}", index + 1))?);
    }
    let (output, metrics) = Dataflow::new(args.capacity)?.execute(input)?;
    let stdout = io::stdout();
    let mut writer = io::BufWriter::new(stdout.lock());
    for value in output { serde_json::to_writer(&mut writer, &value)?; writer.write_all(b"\n")?; }
    writer.flush()?;
    eprintln!("received={} emitted={} filtered={} elapsed_us={}",
        metrics.received, metrics.emitted, metrics.filtered, metrics.elapsed.as_micros());
    Ok(())
}
