use anyhow::{Context, Result};
use clap::Parser;
use serde_json::Value;
use std::io::{self, BufRead, Write};
use stratum::Dataflow;

#[derive(Debug, Parser)]
#[command(name = "stratum", version, about = "Bounded streaming JSONL dataflow runner")]
struct Args {
    /// Maximum records buffered at each runtime boundary.
    #[arg(long, default_value_t = 256)]
    capacity: usize,
    /// Emit JSON arrays containing this many records (final partial batch is flushed).
    #[arg(long)]
    batch_size: Option<usize>,
}

fn main() -> Result<()> {
    let args = Args::parse();
    let input = io::stdin().lines().enumerate().filter_map(|(index, line)| {
        match line {
            Ok(line) if line.trim().is_empty() => None,
            Ok(line) => Some(serde_json::from_str::<Value>(&line)
                .with_context(|| format!("parsing JSON on input line {}", index + 1))),
            Err(error) => Some(Err(error).with_context(|| format!("reading input line {}", index + 1))),
        }
    });
    let stdout = io::stdout();
    let mut writer = io::BufWriter::new(stdout.lock());
    let mut flow = Dataflow::new(args.capacity)?;
    if let Some(size) = args.batch_size {
        flow = flow.batch(size)?;
    }
    let metrics = flow.run(input, |value| {
        serde_json::to_writer(&mut writer, &value)?;
        writer.write_all(b"\n")?;
        writer.flush()?;
        Ok(())
    })?;
    eprintln!("received={} emitted={} filtered={} elapsed_us={}",
        metrics.received, metrics.emitted, metrics.filtered, metrics.elapsed.as_micros());
    Ok(())
}
