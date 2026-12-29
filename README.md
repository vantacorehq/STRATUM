# STRATUM

**A bounded dataflow runtime for streaming workloads.**

STRATUM executes an ordered chain of stateful operators on a dedicated worker thread. Bounded ingress and egress queues apply backpressure across the pipeline. The `run` API streams outputs to a sink; the `execute` convenience API collects them in memory.

## Runtime

- Bounded ingress via Rust sync_channel.
- Ordered, stateful map and filter operators.
- Fixed-size tumbling batches with final partial-batch flushing at end-of-stream.
- Stateful fold/reduction operator that emits one aggregate after end-of-stream.
- Operator error propagation.
- Per-run received, emitted, filtered, and elapsed-time metrics.
- Streaming JSON Lines CLI: records are parsed and emitted incrementally, without buffering the full input or output.
- Linux, Windows, and macOS CI.

## Build

Run cargo build --release, cargo test --all-targets, and cargo clippy --all-targets -- -D warnings.

## CLI

Pipe one JSON value per line to `cargo run --release -- --capacity 64`. Each input record is emitted unchanged on stdout; counters are written to stderr. Malformed JSON is rejected with its input line number. Add `--batch-size 128` to emit arrays of 128 records; the final partial array is flushed when stdin closes.

## Semantics and limits

The runtime is a single-worker, ordered pipeline. Its operator graph supports record transforms, filtering, tumbling batches, and stateful end-of-stream reductions. Queue capacity bounds pending records at each runtime boundary; it does not bound the size of an individual JSON value or the memory held by a batch operator (bounded by its configured record count, not byte size). The run API can keep application-level output streaming, while execute intentionally collects its result vector. Operators execute serially. This release does not claim parallel partitioning, durable checkpoints, distributed execution, or crash recovery. Those capabilities require separate consistency protocols and will not be represented as implemented until backed by code and tests.

## License

Apache-2.0
