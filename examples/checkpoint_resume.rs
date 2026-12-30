use anyhow::{Context, Result};
use serde_json::json;
use std::path::PathBuf;
use stratum::checkpoint::{Checkpoint, CheckpointStore};

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let path = PathBuf::from(args.next().unwrap_or_else(|| "stratum.checkpoint".into()));
    let stop_after = args
        .next()
        .map(|value| {
            value
                .parse::<u64>()
                .context("stop-after must be an integer")
        })
        .transpose()?
        .unwrap_or(100)
        .min(100);

    let (mut sequence, mut offset, mut sum) = if path.exists() {
        let saved = CheckpointStore::load(&path)?;
        (
            saved.sequence,
            saved.input_offset,
            saved.state["sum"]
                .as_u64()
                .context("checkpoint state has no unsigned sum")?,
        )
    } else {
        (0, 0, 0)
    };

    let start_offset = offset;
    for value in start_offset..stop_after {
        sum += value;
        offset = value + 1;
        if offset % 10 == 0 || offset == stop_after {
            sequence += 1;
            CheckpointStore::save(
                &path,
                &Checkpoint {
                    sequence,
                    input_offset: offset,
                    state: json!({"sum": sum}),
                },
            )?;
        }
    }

    println!(
        "checkpoint={} sequence={} offset={} sum={}",
        path.display(),
        sequence,
        offset,
        sum
    );
    Ok(())
}
