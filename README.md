# TailSieve

**TailSieve** is a high-throughput, memory-bounded **OTLP Tail-Sampling Telemetry Engine** written in pure Go directly against OTLP Protobuf (`go.opentelemetry.io/proto/otlp`), `grpc-go`, and the Go standard library—zero Collector SDK bloat, zero global locks, and zero goroutine-per-trace timers.

TailSieve sits on the observability data plane: it ingests native OTLP/gRPC (`:4317`) and OTLP/HTTP (`:4318`) spans (including `gen_ai.*` traces from **AegisFast**), buffers active traces in a sharded store until `decision_wait`, filters out routine 200 OK noise while retaining errors, high-latency outliers, and LLM telemetry, and forwards sampled batches downstream to Jaeger/Tempo.

![TailSieve Live Demo](docs/demo.gif)

## Architecture

```mermaid
flowchart LR
    Prod["Producers / AegisFast / loadgen"] --> Ingest["Native OTLP Ingest (gRPC :4317 / HTTP :4318)"]
    Ingest --> Mem["Atomic CAS Memory Limiter (Soft / Hard Ceiling)"]
    Mem --> Store["64-Shard TraceStore + Timing Wheel + Late-Span Cache"]
    Store --> Policy["Ordered Policy Engine (Error, Latency, gen_ai.*, FNV Hash)"]
    Policy --> Exp["Bounded Batched OTLP/gRPC Exporter (Retry + Jitter)"]
    Exp --> Jaeger["Jaeger / Downstream OTLP Collector"]
    Mem -.->|"Hard-Limit Spike"| FR["Admin :9090 (/metrics, pprof, FlightRecorder)"]
```

Full engineering tradeoffs and multi-node Tier-1 consistent-hash scaling design: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

## Core Engineering Pillars

1. **64-Shard Trace Store (Zero Global Lock):** Partitions active traces directly by `traceID[0] & (numShards - 1)` with cache-line-padded shards and pre-allocated span slices.
2. **Tick-Driven Timing Wheel (No Goroutine-Per-Trace):** Single scheduler goroutine sweeping expired per-shard ring buckets every `100ms` instead of spawning `time.AfterFunc` timers per trace.
3. **Composable Policy Engine + Late-Span Decision Cache:** Short-circuiting rules for error status, tail latency, typed span/resource attributes (`gen_ai.usage.output_tokens`, `gen_ai.system`), and deterministic `FNV-1a` probabilistic sampling, backed by a bounded per-shard TTL cache so late child spans honor the original keep/drop verdict.
4. **Hard Memory Ceiling + Load Shedding:** Lock-free `atomic.Int64` CAS byte accounting (`proto.Size(span)` + fixed struct overhead). Crossing the soft limit triggers immediate eviction of oldest undecided buckets; hitting the hard limit rejects excess RPCs with `codes.ResourceExhausted` / `HTTP 429` and snapshots `runtime/trace.FlightRecorder`.
5. **Bounded Batched Exporter + Graceful Shutdown:** Decoupled bounded channel with `max_batch_size` / `flush_interval` batching, exponential backoff + jitter on transient gRPC failures, ordered `SIGINT`/`SIGTERM` drain, and zero leaked goroutines verified by `goleak`.

## Verification Proofs

### Proof 1 — Lock-Contention & Allocation `benchstat`

Measured on `linux/amd64` (`11th Gen Intel Core i5-1135G7 @ 2.40GHz`, Go `1.27.5`) comparing a naive single-global-mutex store against `ShardedStore` (64 shards) across 16, 32, and 64 concurrent producers (`go test -run=^$ -bench=BenchmarkTraceStoreIngest -benchmem -count=6 ./internal/store`):

| Producers | Naive Global Mutex (`ns/op`) | 64-Shard Store (`ns/op`) | Delta (`benchstat`) | Amortized `allocs/op` |
|---:|---:|---:|---:|---:|
| 16 | `337.1n ± 18%` | `213.5n ± 23%` | **`-36.68%` (`p=0.002`)** | `0` |
| 32 | `322.9n ± 19%` | `236.8n ± 16%` | **`-26.66%` (`p=0.004`)** | `0` |
| 64 | `408.2n ± 15%` | `193.1n ± 12%` | **`-52.69%` (`p=0.002`)** | `0` |
| **geomean** | `354.2n` | `213.7n` | **`-39.66%`** | `0` |

**`pprof` Mutex & Allocation Findings (64 Producers):**
- **Mutex delay (`-mutexprofile`):** `149.86s` total lock delay in `naiveGlobalStore.AddSpan` dropped to `57.98s` in `ShardedStore.AddSpan` (**`-61.3%` contention delay**).
- **Alloc space (`-memprofile`):** `98.58%` (`902.31MB / 915.33MB`) of benchmark allocation space is expected slice backing growth inside `(*TraceData).appendSpan` as millions of spans accumulate onto 4,096 un-drained keys, with zero accidental per-op hot-path allocations (`0 allocs/op` amortized).

### Proof 2 — Memory Ceiling, Downstream Stall Chaos & Mutation Test

Verified in `cmd/proxy/chaos_test.go` (`go test -race -v -run 'TestChaos|TestMutation' ./cmd/proxy`):

- **Chaos Survival (`TestChaosMemoryCeilingAndDownstreamStallSurvival`):**
  - Downstream collector stalled while 16 concurrent producers blasted heavy `gen_ai.*` batches against a `524,288 B` (`512 KiB`) hard cap.
  - **Peak buffered bytes:** `523,740 B` (strictly <= `524,288 B` hard cap, zero overshoot).
  - **Load shedding:** `265` accepted RPCs, `375` cleanly rejected with `codes.ResourceExhausted`, `0` unexpected errors.
  - **Overload capture:** `1` non-empty `runtime/trace.FlightRecorder` snapshot written on hard-limit spike; `0` buffered bytes and `0` leaked goroutines after shutdown.
- **Mutation Proof (`TestMutationWithoutLimiterTriggersUnboundedGrowth`):**
  - Bypassing the memory limiter under the same workload caused buffered bytes to grow unbounded to `2,408,000 B` (**`4.59×`** the `512 KiB` cap across `1,600` active traces).

### Proof 3 — Deterministic Concurrency & Zero-Leak Suite

- `testing/synctest` (`synctest.Test`) verifies `5s` `decision_wait` bucket expiration, soft-limit early scheduler wakeups, `30s` late-span cache TTL expiry, and exporter `flush_interval` + retry backoff in **~10–30ms** with zero flaky wall-clock sleeps.
- `go.uber.org/goleak` (`goleak.VerifyTestMain`) enforces **0 leaked goroutines** across every package and full end-to-end `App.Shutdown` integration tests.

```bash
make lint
make test-race
```

## Quickstart (1-Command Live Demo)

Spin up **TailSieve** (`:4317` gRPC, `:4318` HTTP, `:9090` `/metrics`), **Jaeger UI** (`:16686`), and **Prometheus** (`:9091`):

```bash
make demo-up
```

Generate realistic traffic (errors, tail-latency spikes, `gen_ai.*` LLM spans, and delayed late child spans):

```bash
make build
./bin/loadgen -endpoint=127.0.0.1:4317 -duration=15s -workers=8 -rps=200 -error-rate=0.08 -slow-rate=0.08 -genai-rate=0.12 -late-rate=0.05
```

Inspect live telemetry:
- **Jaeger UI:** `http://localhost:16686` (filter service `aegisfast-gateway` to inspect sampled errors, slow traces, and `gen_ai.*` traces)
- **Prometheus:** `http://localhost:9091`
- **Raw Metrics / pprof:** `http://localhost:9090/metrics` and `http://localhost:9090/debug/pprof/`

Tear down cleanly:

```bash
make demo-down
```

## Project Layout

```text
tailsieve/
├── cmd/
│   ├── proxy/
│   └── loadgen/
├── internal/
│   ├── config/
│   ├── ingest/
│   ├── store/
│   ├── memory/
│   ├── policy/
│   ├── exporter/
│   └── metrics/
├── deploy/
├── docs/
├── Dockerfile
├── LICENSE
└── Makefile
```

## License

Released under the [MIT License](LICENSE).
