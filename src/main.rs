use anyhow::{anyhow, Context, Result};
use clap::Parser;
use serde_json::Value;
use std::io::{self, BufRead, BufReader, Write};
use stratum::Dataflow;

const MAX_JSON_LINE_BYTES: usize = 8 * 1024 * 1024;

struct JsonLines<R> {
    reader: R,
    line: Vec<u8>,
    line_number: u64,
    overflow: bool,
    finished: bool,
}

impl<R: BufRead> JsonLines<R> {
    fn new(reader: R) -> Self {
        Self {
            reader,
            line: Vec::with_capacity(8 * 1024),
            line_number: 0,
            overflow: false,
            finished: false,
        }
    }
}

impl<R: BufRead> Iterator for JsonLines<R> {
    type Item = Result<Value>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        loop {
            self.line.clear();
            self.overflow = false;
            let mut saw_bytes = false;
            loop {
                let (take, newline) = match self.reader.fill_buf() {
                    Ok(available) => {
                        if available.is_empty() {
                            self.finished = true;
                            if !saw_bytes {
                                return None;
                            }
                            break;
                        }
                        saw_bytes = true;
                        let newline = available.iter().position(|byte| *byte == b'\n');
                        let take = newline.map_or(available.len(), |position| position + 1);
                        if !self.overflow {
                            let next_len = self.line.len().checked_add(take);
                            if next_len.map_or(true, |length| length > MAX_JSON_LINE_BYTES) {
                                self.overflow = true;
                                self.line.clear();
                            } else {
                                self.line.extend_from_slice(&available[..take]);
                            }
                        }
                        (take, newline.is_some())
                    }
                    Err(error) => {
                        self.finished = true;
                        return Some(Err(anyhow!("reading JSONL input: {error}")));
                    }
                };
                self.reader.consume(take);
                if newline {
                    break;
                }
            }

            self.line_number = self.line_number.saturating_add(1);
            if self.overflow {
                return Some(Err(anyhow!(
                    "input line {} exceeds the {} byte limit",
                    self.line_number,
                    MAX_JSON_LINE_BYTES
                )));
            }
            while self
                .line
                .last()
                .is_some_and(|byte| *byte == b'\n' || *byte == b'\r')
            {
                self.line.pop();
            }
            if self.line.iter().all(u8::is_ascii_whitespace) {
                if self.finished {
                    return None;
                }
                continue;
            }
            return Some(
                serde_json::from_slice::<Value>(&self.line)
                    .with_context(|| format!("parsing JSON on input line {}", self.line_number)),
            );
        }
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "stratum",
    version,
    about = "Bounded streaming JSONL dataflow runner"
)]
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
    let input = JsonLines::new(BufReader::new(io::stdin()));
    let stdout = io::stdout();
    let mut writer = io::BufWriter::new(stdout.lock());
    let mut flow = Dataflow::new(args.capacity)?;
    if let Some(size) = args.batch_size {
        flow = flow.batch(size)?;
    }
    let metrics = flow.run(input, |value| {
        serde_json::to_writer(&mut writer, &value)?;
        writer.write_all(b"\\n")?;
        writer.flush()?;
        Ok(())
    })?;
    eprintln!(
        "received={} emitted={} filtered={} elapsed_us={}",
        metrics.received,
        metrics.emitted,
        metrics.filtered,
        metrics.elapsed.as_micros()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn jsonl_reader_parses_records_and_skips_blank_lines() {
        let input = b"{\"id\":1}\n\n{\"id\":2}\r\n";
        let values = JsonLines::new(Cursor::new(input))
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            values,
            vec![serde_json::json!({"id": 1}), serde_json::json!({"id": 2})]
        );
    }

    #[test]
    fn jsonl_reader_reports_line_number_for_malformed_json() {
        let mut input = JsonLines::new(Cursor::new(b"{}\n{bad}\n".to_vec()));
        assert!(input.next().unwrap().is_ok());
        assert!(input
            .next()
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("input line 2"));
    }

    #[test]
    fn jsonl_reader_rejects_oversized_line_and_recovers_at_next_boundary() {
        let mut bytes = vec![b'x'; MAX_JSON_LINE_BYTES + 1];
        bytes.extend_from_slice(b"\n{\"ok\":true}\n");
        let mut input = JsonLines::new(Cursor::new(bytes));
        assert!(input
            .next()
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("exceeds"));
        assert_eq!(
            input.next().unwrap().unwrap(),
            serde_json::json!({"ok": true})
        );
        assert!(input.next().is_none());
    }

    #[test]
    fn jsonl_reader_accepts_final_record_without_newline() {
        let values = JsonLines::new(Cursor::new(b"{\"final\":true}".to_vec()))
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(values, vec![serde_json::json!({"final": true})]);
    }
}
