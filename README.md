# STRATUM

<p align="center">
  <img src="docs/banner.svg" alt="STRATUM bounded streaming dataflow runtime banner" width="100%">
</p>

<p align="left">
  [![CI](https://github.com/vantacorehq/STRATUM/actions/workflows/ci.yml/badge.svg)](https://github.com/vantacorehq/STRATUM/actions/workflows/ci.yml)
  ![Rust 1.79+](https://img.shields.io/badge/Rust-1.79%2B-DEA584?logo=rust&logoColor=white)
  ![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-2EA44F)
</p>
**A bounded dataflow runtime for streaming workloads.**

STRATUM executes an ordered operator graph with bounded ingress and egress backpressure. Stateful operators run on a dedicated coordinator worker; `parallel_map` uses a bounded Rayon pool to transform each configured batch concurrently while preserving record order. The `run` API streams outputs to a sink; the `execute` convenience API collects them in memory.

## Runtime

- Bounded ingress via Rust sync_channel.
- Ordered, stateful map and filter operators.
- Bounded parallel-map stage with configurable worker count and batch size; output order is deterministic.
- Stable keyed sharding: records sharing a key are assigned to the same shard and processed serially within that shard while independent shards execute concurrently.
- Non-blocking bounded-channel sink adapter that returns explicit full/disconnected errors instead of waiting or dropping records.
- Executor-independent asynchronous sink contract with readiness, send, flush, and a bounded bridge that propagates sink backpressure.
- Fixed-size tumbling batches with final partial-batch flushing at end-of-stream.
- Stateful fold/reduction operator that emits one aggregate after end-of-stream.
- Operator error propagation.
- Per-run received, emitted, filtered, and elapsed-time metrics.
- Durable checkpoint store with atomic file replacement, bounded payloads, CRC32C validation, and parent-directory sync on Unix. Regression tests reject every truncated prefix and every single-bit corruption in a fixture checkpoint.
- Streaming JSON Lines CLI: records are parsed and emitted incrementally, without buffering the full input or output.
- Linux, Windows, and macOS CI.

## Build

Run cargo build --release, cargo test --all-targets, and cargo clippy --all-targets -- -D warnings.

## Parallel execution example

Run `cargo run --release --example parallel_map` to execute a CPU-bound transform across four workers in bounded batches. Run `cargo bench --bench runtime` for a native iterator baseline plus serial, parallel, keyed-parallel, async-sink, and non-blocking try-send throughput and p50/p99 per-trial latency over 5 warmups followed by 101 measured trials per workload. CI runs the release benchmark on Ubuntu and uploads the raw measurements as the `stratum-runtime-benchmarks` artifact; debug-profile numbers emitted by `cargo test --all-targets` are not release benchmark claims. Run `cargo run --release --example checkpoint_resume -- state.checkpoint 25`, then repeat without the final `25` to resume from the saved input offset. The examples demonstrate runtime behavior; benchmark output is generated on the target machine and uploaded by CI, not hard-coded as a universal performance claim.

## Measured reference run

A GitHub-hosted Ubuntu release run on 2026-12-31 used 5 warmups and 101 measured trials of 8,192 records each. Throughput is averaged over the measured run; p50/p99 are wall-clock times for one 8,192-record trial.

| Mode | Throughput | p50 | p99 |
|---|---:|---:|---:|
| Native iterator baseline | 1,603,612 records/s | 5.100 ms | 5.262 ms |
| STRATUM serial map | 300,503 records/s | 27.716 ms | 31.633 ms |
| Parallel map, 4 workers | 855,489 records/s | 9.468 ms | 11.406 ms |
| Keyed parallel map, 4 workers | 847,696 records/s | 9.622 ms | 11.422 ms |
| Async sink map | 408,638 records/s | 20.244 ms | 22.185 ms |
| Non-blocking try-send sink map | 646,856 records/s | 12.636 ms | 13.877 ms |

The try-send run uses a bounded channel sized to the complete 8,192-record workload and drains it after the run; it measures successful non-blocking sends without a slow-consumer contention scenario. The native iterator is the lower-overhead reference, not a competing streaming runtime. These figures are one Ubuntu runner sample, not portable performance guarantees.

## CLI

Pipe one JSON value per line to `cargo run --release -- --capacity 64`. Each input record is emitted unchanged on stdout; counters are written to stderr. Malformed JSON is rejected with its input line number. Add `--batch-size 128` to emit arrays of 128 records; the final partial array is flushed when stdin closes.

## Semantics and limits

The coordinator remains single-threaded and preserves graph order. `parallel_map(workers, batch_size, f)` executes each full batch concurrently in a dedicated Rayon pool and emits results in input order; its final partial batch is flushed at end-of-stream. `keyed_parallel_map` partitions each batch using a stable FNV-1a key hash, processes each shard sequentially, and runs shards concurrently. `run_try_send` is a non-blocking bounded-channel adapter: it fails explicitly when the sink is full or disconnected. `run_async` drives the runtime-independent `AsyncSink` readiness/send/flush contract from a Future and uses a bounded bridge to apply backpressure without depending on Tokio or another executor. Its future resolves to the sink together with runtime metrics, so callers can inspect sink output and completion statistics after flushing. Worker count is capped at 256 and batch size at 65,536 records to prevent unbounded resource requests. Queue capacity bounds pending records at each runtime boundary, while the parallel stage additionally bounds its in-flight batch by `batch_size`. The checkpoint store persists caller-supplied state and input offsets in an atomic, CRC32C-verified file. It is a persistence primitive, not automatic exactly-once recovery: applications must define source-offset commits and restore operator state. Distributed scheduling and transactional sink integration are not implemented.

## Supply-chain and releases

The repository commits `Cargo.lock` and runs tests and Clippy with `--locked`. The standard-library-only `scripts/generate_sbom.py` emits a deterministic CycloneDX 1.5 inventory from Cargo metadata and lockfile checksums.

Pushing a `v*` tag starts the release workflow. It builds the CLI twice with pinned inputs and normalized source paths, rejects byte differences, then publishes the binary, SBOM, and a verified `SHA256SUMS` file. The comparison proves same-runner byte identity for that source revision, lockfile, and installed Rust toolchain. It does not claim cross-platform or cross-toolchain bit identity; the workflow currently uses the runner's stable toolchain.

## License

Apache-2.0


## Input limits

The JSONL CLI enforces an 8 MiB per-record line limit. Oversized records are drained to the next newline without retaining the rest of the payload, reported with their input line number, and do not prevent the reader from resynchronizing at the next record boundary.
