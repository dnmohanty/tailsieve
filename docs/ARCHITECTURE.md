# TailSieve Architecture & Engineering Tradeoffs

TailSieve is a standalone, single-binary **OTLP Tail-Sampling Telemetry Engine** written directly against `go.opentelemetry.io/proto/otlp`, `google.golang.org/grpc`, and the Go standard library without wrapping the OpenTelemetry Collector framework.

## 1. End-to-End Wire Path

```mermaid
flowchart LR
    Producers["Producers (AegisFast / Services / loadgen)"]
    GRPC["OTLP/gRPC :4317"]
    HTTP["OTLP/HTTP :4318 (/v1/traces)"]
    Limiter["Atomic CAS Memory Limiter (Soft/Hard Watermarks)"]
    Store["64-Shard TraceStore + Per-Shard Timing Wheel + Late Cache"]
    Policy["Ordered Policy Engine (Error, Latency, gen_ai.*, Hash)"]
    Exporter["Bounded Channel + Batched OTLP/gRPC Exporter"]
    Jaeger["Downstream OTLP Receiver (Jaeger / Tempo)"]
    Admin["Admin :9090 (/metrics, /healthz, /debug/pprof, FlightRecorder)"]

    Producers --> GRPC
    Producers --> HTTP
    GRPC --> Limiter
    HTTP --> Limiter
    Limiter -->|"Hard Limit Exceeded"| GRPC
    Limiter -->|"HTTP 429"| HTTP
    Limiter --> Store
    Store -->|"Tick Sweep / Soft Eviction"| Policy
    Policy -->|"Keep"| Exporter
    Store -->|"Late Cache Keep"| Exporter
    Exporter --> Jaeger
    Limiter -.->|"Overload Snapshot"| Admin
```

## 2. Core Design Decisions & Tradeoffs

### 2.1 Zero-Hash Sharding (`traceID[0] & (numShards - 1)`)
- **Decision:** Partition active traces across N shards (default 64, validated power-of-2 up to 256) using the first byte of the 16-byte OTLP `TraceID`.
- **Why:** OpenTelemetry `TraceID` values are 16 uniformly random bytes. Masking `traceID[0]` eliminates hashing overhead on the ingest hot path and distributes lock contention across shards.
- **Cache-line padding:** Each shard struct includes a 64-byte pad to avoid mutex false sharing across CPU cores.
- **Lock discipline:** Critical sections perform only an O(1) map lookup, pre-allocated slice append (`initial_spans_per_trace`), and timing-wheel bucket append. Protobuf sizing (`proto.Size`) and atomic byte reservation occur outside the shard lock.

### 2.2 Tick-Driven Timing Wheel vs. `time.AfterFunc`
- **Decision:** Use a per-shard ring buffer of `waitTicks + 1` buckets swept by a single scheduler goroutine ticking every `tick_interval` (default `100ms`).
- **Why:** Spawning a timer or goroutine per trace collapses under 50k+ traces/sec due to runtime timer heap contention and goroutine stack pressure. Bulk bucket sweeps amortize scheduling cost across thousands of traces per tick.
- **Tradeoff:** Expiration granularity is bounded by `tick_interval` (`decision_wait` ± 100ms), negligible compared to multi-second tail-sampling windows.

### 2.3 Exact Hard Memory Ceiling & Two-Tier Watermarks
- **Decision:** Track buffered span and trace memory in a single `atomic.Int64` updated via lock-free CAS (`Reserve` / `Release`) using `proto.Size(span) + per_span_overhead_bytes` plus `per_trace_overhead_bytes`.
- **Soft Watermark:** Signals the scheduler immediately over a non-blocking channel to walk the oldest timing-wheel buckets first and force early policy evaluation until buffered bytes drop to 85% of the soft limit.
- **Hard Watermark:** Rejects new spans immediately before acquiring any shard lock, returning `codes.ResourceExhausted` (gRPC) or `HTTP 429` (HTTP) and triggering a cooldown-guarded `runtime/trace.FlightRecorder` ring-buffer snapshot.
- **Tradeoff:** `proto.Size` plus fixed overhead approximates Go heap footprint without triggering `runtime.ReadMemStats` stalls, while guaranteeing a hard upper bound on buffered telemetry. Under extreme multi-core ingest, per-shard batched reservations could further reduce shared atomic cache-line contention.

### 2.4 Composable Policy Engine & Late-Span Decision Cache
- **Decision:** Evaluate traces through a short-circuiting ordered rule chain:
  1. Error status (`STATUS_CODE_ERROR`)
  2. Trace tail latency (`max(end_time) - min(start_time) > min_latency`)
  3. Span and resource attribute predicates (e.g., `gen_ai.usage.output_tokens > 1000`, `gen_ai.system == "openai"`)
  4. Deterministic probabilistic sampling (`FNV-1a(TraceID) % 10000 < threshold`)
- **Late-Span Cache:** Each shard owns a bounded ring cache (`late_decision_cache_size / numShards`) with TTL (default `30s`). Late-arriving async child spans hit the cache before touching the trace map: kept traces forward immediately; dropped traces drop cleanly and release reserved bytes without creating orphan traces.

### 2.5 Decoupled Batched Exporter & Graceful Shutdown
- **Decision:** Policy evaluation never performs blocking network I/O. Sampled traces enter a bounded channel drained by an exporter worker that batches by `max_batch_size` or `flush_interval` and retries transient gRPC errors with exponential backoff plus jitter.
- **Backpressure boundary:** If the downstream collector stalls and the bounded channel fills, new enqueues drop and increment `tailsieve_dropped_traces_total{reason="exporter_full"}` instead of stalling the timing wheel and cascading into an OOM.
- **Graceful teardown:** On `SIGINT`/`SIGTERM`, gRPC and HTTP ingest stop accepting new RPCs, the timing wheel halts, all remaining buffered traces are force-evaluated, the exporter flushes its final batch within `shutdown_timeout`, and `goleak` verifies zero leaked goroutines.

## 3. Scaling Beyond a Single Node (Tier-1 Consistent-Hash Routing)

Tail sampling is stateful by `TraceID`: every span belonging to a given trace must land on the same sampling instance so the full trace duration, error status, and attributes are visible before `decision_wait` expires.

TailSieve v1 focuses on single-node throughput, memory safety, and deterministic concurrency. Horizontal scaling follows a two-tier architecture:

```mermaid
flowchart LR
    Apps["Producers"] --> Tier1["Tier-1 Stateless TraceID Routers (Consistent Hash Ring)"]
    Tier1 -->|"Hash(TraceID) -> Node A"| TS1["Tier-2 TailSieve #1"]
    Tier1 -->|"Hash(TraceID) -> Node B"| TS2["Tier-2 TailSieve #2"]
    Tier1 -->|"Hash(TraceID) -> Node C"| TS3["Tier-2 TailSieve #3"]
    TS1 --> Backend["Jaeger / Tempo"]
    TS2 --> Backend
    TS3 --> Backend
```

- **Tier-1 Routing Contract:** Stateless OTLP forwarders extract `TraceID` per span and route spans via a consistent hash ring with virtual nodes (the same ring mechanics used in `ShardedKV`) to a Tier-2 `TailSieve` instance.
- **Rebalance behavior:** Adding or removing a Tier-2 node remaps only `1/K` of active `TraceID`s while keeping remaining traces sticky to their existing node.
- **Zero-coordination Tier-2:** Because `TraceID` affinity is enforced at Tier-1, Tier-2 `TailSieve` instances require zero cross-node RPCs, consensus, or shared state.
