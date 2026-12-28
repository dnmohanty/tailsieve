package store

import (
	"sync"
	"time"

	"github.com/dnmohanty/tailsieve/internal/memory"
	"github.com/dnmohanty/tailsieve/internal/metrics"
)

type TraceHandler func(td *TraceData, dec Decision)
type LateSpanHandler func(rec SpanRecord, dec Decision)

type Scheduler struct {
	store      *ShardedStore
	eval       Evaluator
	onKeep     TraceHandler
	onLateKeep LateSpanHandler
	metrics    *metrics.Metrics
	nowFn      func() time.Time
	softCh     chan struct{}
	stopCh     chan struct{}
	doneCh     chan struct{}
	startOnce  sync.Once
	stopOnce   sync.Once
	started    bool
	mu         sync.Mutex
}

func NewScheduler(
	st *ShardedStore,
	eval Evaluator,
	onKeep TraceHandler,
	onLateKeep LateSpanHandler,
	m *metrics.Metrics,
) *Scheduler {
	return &Scheduler{
		store:      st,
		eval:       eval,
		onKeep:     onKeep,
		onLateKeep: onLateKeep,
		metrics:    m,
		nowFn:      time.Now,
		softCh:     make(chan struct{}, 1),
		stopCh:     make(chan struct{}),
		doneCh:     make(chan struct{}),
	}
}

func (s *Scheduler) Start() {
	s.startOnce.Do(func() {
		s.mu.Lock()
		s.started = true
		s.mu.Unlock()
		go s.run()
	})
}

func (s *Scheduler) Stop() {
	s.stopOnce.Do(func() {
		close(s.stopCh)
		s.mu.Lock()
		started := s.started
		s.mu.Unlock()
		if started {
			<-s.doneCh
		}
	})
}

func (s *Scheduler) HandleSpan(id TraceID, rec SpanRecord, now time.Time) (IngestResult, error) {
	res, err := s.store.AddSpan(id, rec, now)
	if err != nil {
		return res, err
	}
	if res.LateHit {
		if res.LateDecision.Keep && s.onLateKeep != nil {
			s.onLateKeep(rec, res.LateDecision)
		}
		return res, nil
	}
	if res.Watermark == memory.WatermarkSoftExceeded {
		select {
		case s.softCh <- struct{}{}:
		default:
		}
	}
	return res, nil
}

func (s *Scheduler) run() {
	defer close(s.doneCh)
	ticker := time.NewTicker(s.store.TickInterval())
	defer ticker.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			now := s.nowFn()
			s.StepTick(now)
			s.EnforceSoftLimit(now)
		case <-s.softCh:
			s.EnforceSoftLimit(s.nowFn())
		}
	}
}

func (s *Scheduler) StepTick(now time.Time) int {
	total := 0
	numShards := s.store.NumShards()
	for i := range numShards {
		expired := s.store.SweepShardTick(i)
		if len(expired) == 0 {
			continue
		}
		total += len(expired)
		decisions := make([]TraceDecision, len(expired))
		for idx, td := range expired {
			dec := s.evaluateAndDispatch(td, now)
			decisions[idx] = TraceDecision{ID: td.ID, Decision: dec}
		}
		s.store.RecordShardDecisions(i, decisions, now)
	}
	return total
}

func (s *Scheduler) EnforceSoftLimit(now time.Time) int {
	lim := s.store.Limiter()
	if lim == nil || lim.CurrentBytes() < lim.SoftLimit() {
		return 0
	}
	target := (lim.SoftLimit() * 85) / 100
	evicted := s.store.EvictOldestUntil(target)
	if len(evicted) == 0 {
		return 0
	}
	decisions := make([]TraceDecision, len(evicted))
	for i, td := range evicted {
		dec := s.evaluateAndDispatch(td, now)
		decisions[i] = TraceDecision{ID: td.ID, Decision: dec}
	}
	s.store.RecordDecisions(decisions, now)
	return len(evicted)
}

func (s *Scheduler) DrainAndEvaluate(now time.Time) int {
	drained := s.store.DrainAll()
	if len(drained) == 0 {
		return 0
	}
	decisions := make([]TraceDecision, len(drained))
	for i, td := range drained {
		dec := s.evaluateAndDispatch(td, now)
		decisions[i] = TraceDecision{ID: td.ID, Decision: dec}
	}
	s.store.RecordDecisions(decisions, now)
	return len(drained)
}

func (s *Scheduler) evaluateAndDispatch(td *TraceData, now time.Time) Decision {
	var dec Decision
	if s.eval != nil {
		dec = s.eval.Evaluate(td)
	}
	if s.metrics != nil {
		if !td.FirstSeen.IsZero() {
			lat := now.Sub(td.FirstSeen).Seconds()
			if lat < 0 {
				lat = 0
			}
			s.metrics.DecisionLatencySeconds.Observe(lat)
		}
		if dec.Keep {
			policyName := dec.Policy
			if policyName == "" {
				policyName = "unknown"
			}
			s.metrics.SampledTraces.WithLabelValues(policyName).Inc()
		} else {
			s.metrics.DroppedTraces.WithLabelValues("policy_drop").Inc()
			s.metrics.DroppedSpans.WithLabelValues("policy_drop").Add(float64(len(td.Spans)))
		}
	}
	if dec.Keep && s.onKeep != nil {
		s.onKeep(td, dec)
	}
	return dec
}
