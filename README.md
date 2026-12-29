# STRATUM

**A bounded dataflow runtime for streaming workloads.**

STRATUM executes an ordered chain of stateful operators on a dedicated worker thread. Its bounded input queue makes backpressure explicit: when the consumer cannot keep up, producers block instead of allowing pending ingress to grow without bound.

## Runtime

- Bounded ingress via Rust sync_channel.
- Ordered, stateful map and filter operators.
- Operator error propagation.
- Per-run received, emitted, filtered, and elapsed-time metrics.
- JSON Lines CLI for structured records.
- Linux, Windows, and macOS CI.

## Build

Run cargo build --release, cargo test --all-targets, and cargo clippy --all-targets -- -D warnings.

## CLI

Pipe one JSON value per line to cargo run --release -- --capacity 64. Each input record is emitted unchanged on stdout; counters are written to stderr. Malformed JSON is rejected with its input line number.

## Semantics and limits

The initial runtime is a single-worker, ordered pipeline. Queue capacity bounds pending ingress records; it does not bound the size of an individual JSON value or the output vector returned by execute. Operators execute serially. This release does not claim parallel partitioning, durable checkpoints, distributed execution, or crash recovery. Those capabilities require separate consistency protocols and will not be represented as implemented until backed by code and tests.

## License

Apache-2.0
