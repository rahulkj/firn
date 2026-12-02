package pipeline

import (
	"testing"

	"github.com/rahulkj/firn/internal/integration"
)

// gatherStageOps returns the observed sample count per `op` label for
// firn_integration_op_seconds from the given metrics registry.
func gatherStageOps(t *testing.T, m *integration.Metrics) map[string]float64 {
	t.Helper()
	mfs, err := m.Gather().Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	counts := map[string]float64{}
	for _, mf := range mfs {
		if mf.GetName() != "firn_integration_op_seconds" {
			continue
		}
		for _, mtr := range mf.GetMetric() {
			var op string
			for _, lp := range mtr.GetLabel() {
				if lp.GetName() == "op" {
					op = lp.GetValue()
				}
			}
			if op == "" {
				continue
			}
			if h := mtr.GetHistogram(); h != nil {
				counts[op] = float64(h.GetSampleCount())
			}
		}
	}
	return counts
}

// TestStageLatencyObserved: ADR-018 requires per-stage latency observability;
// the plan-009 slice-3 follow-up wires it as op_seconds{op="stage:<stage>"}.
// Every stage the engine runs on a record (including short-circuits: filter
// drops, route unrouted) must produce exactly one observation.
func TestStageLatencyObserved(t *testing.T) {
	metrics := integration.NewMetrics("pipeline")
	cfg := baseConfig()
	cfg.Stages = []Stage{
		{Type: "filter", Field: "event", Op: "eq", Value: "purchase"},
		{Type: "project", Keep: []string{"user_id"}},
	}
	if _, err := cfg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	cfg.Metrics = metrics

	// Matching record: filter keeps, project runs → both stages observed.
	if _, err := cfg.Process(Record{Value: mustJSON(t, map[string]any{"event": "purchase", "user_id": "u1"}), Source: "topic:raw"}, NewStats(), ""); err != nil {
		t.Fatalf("process: %v", err)
	}
	got := gatherStageOps(t, metrics)
	if got["stage:stages[0]:filter"] < 1 {
		t.Fatalf("filter stage latency observations = %v, want >= 1", got)
	}
	if got["stage:stages[1]:project"] < 1 {
		t.Fatalf("project stage latency observations = %v, want >= 1", got)
	}

	// Non-matching record: filter drops and short-circuits (project not run).
	if _, err := cfg.Process(Record{Value: mustJSON(t, map[string]any{"event": "other", "user_id": "u2"})}, NewStats(), ""); err != nil {
		t.Fatalf("process: %v", err)
	}
	got = gatherStageOps(t, metrics)
	if got["stage:stages[0]:filter"] < 2 {
		t.Fatalf("filter stage latency observations = %v, want >= 2 after a drop", got)
	}
	if got["stage:stages[1]:project"] != 1 {
		t.Fatalf("project stage latency observations = %v, want 1 (drop short-circuits before project)", got)
	}
}
