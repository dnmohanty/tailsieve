package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

type Metrics struct {
	Registry               *prometheus.Registry
	IngestedSpans          prometheus.Counter
	IngestedTraces         prometheus.Counter
	SampledTraces          *prometheus.CounterVec
	DroppedTraces          *prometheus.CounterVec
	DroppedSpans           *prometheus.CounterVec
	ActiveBufferedBytes    prometheus.Gauge
	ActiveBufferedTraces   prometheus.Gauge
	WatermarkTransitions   *prometheus.CounterVec
	DecisionLatencySeconds prometheus.Histogram
	ExporterBatches        *prometheus.CounterVec
	ExporterRetries        prometheus.Counter
	ExporterQueueLength    prometheus.Gauge
	FlightSnapshots        *prometheus.CounterVec
}

func New() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	m := &Metrics{
		Registry: reg,
		IngestedSpans: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "tailsieve",
			Name:      "ingested_spans_total",
			Help:      "Total spans accepted into the telemetry engine.",
		}),
		IngestedTraces: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "tailsieve",
			Name:      "ingested_traces_total",
			Help:      "Total distinct traces initialized in the trace store.",
		}),
		SampledTraces: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "tailsieve",
			Name:      "sampled_traces_total",
			Help:      "Total traces kept by policy name.",
		}, []string{"policy"}),
		DroppedTraces: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "tailsieve",
			Name:      "dropped_traces_total",
			Help:      "Total traces dropped by reason.",
		}, []string{"reason"}),
		DroppedSpans: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "tailsieve",
			Name:      "dropped_spans_total",
			Help:      "Total spans dropped by reason.",
		}, []string{"reason"}),
		ActiveBufferedBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "tailsieve",
			Name:      "buffered_bytes",
			Help:      "Current estimated memory in bytes held by buffered traces.",
		}),
		ActiveBufferedTraces: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "tailsieve",
			Name:      "buffered_traces",
			Help:      "Current number of undecided traces buffered in the store.",
		}),
		WatermarkTransitions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "tailsieve",
			Name:      "memory_watermark_events_total",
			Help:      "Total soft and hard memory watermark threshold events.",
		}, []string{"state"}),
		DecisionLatencySeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "tailsieve",
			Name:      "decision_latency_seconds",
			Help:      "Time elapsed between trace first-seen and sampling decision.",
			Buckets:   []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
		}),
		ExporterBatches: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "tailsieve",
			Name:      "exporter_batches_total",
			Help:      "Total exporter batches by outcome status.",
		}, []string{"status"}),
		ExporterRetries: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "tailsieve",
			Name:      "exporter_retries_total",
			Help:      "Total transient exporter RPC retry attempts.",
		}),
		ExporterQueueLength: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "tailsieve",
			Name:      "exporter_queue_length",
			Help:      "Current number of items waiting in the bounded exporter channel.",
		}),
		FlightSnapshots: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "tailsieve",
			Name:      "flight_recorder_snapshots_total",
			Help:      "Total runtime flight recorder snapshots by status.",
		}, []string{"status"}),
	}

	reg.MustRegister(
		m.IngestedSpans,
		m.IngestedTraces,
		m.SampledTraces,
		m.DroppedTraces,
		m.DroppedSpans,
		m.ActiveBufferedBytes,
		m.ActiveBufferedTraces,
		m.WatermarkTransitions,
		m.DecisionLatencySeconds,
		m.ExporterBatches,
		m.ExporterRetries,
		m.ExporterQueueLength,
		m.FlightSnapshots,
	)

	return m
}
