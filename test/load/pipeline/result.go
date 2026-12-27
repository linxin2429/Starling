package pipeline

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	errInvalid = errors.New("压测无效")
	errFailed  = errors.New("验收不通过")
)

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", errInvalid, fmt.Sprintf(format, args...))
}

func failed(format string, args ...any) error {
	return fmt.Errorf("%w: %s", errFailed, fmt.Sprintf(format, args...))
}

type record struct {
	mu       sync.Mutex
	RunID    string             `json:"run_id"`
	Scenario string             `json:"scenario"`
	Fault    string             `json:"fault,omitempty"`
	Status   string             `json:"status"`
	Metrics  map[string]float64 `json:"metrics"`
	Events   map[string]int64   `json:"event_ms"`
}

func (l *layout) record() *record {
	return &record{
		RunID: l.runID, Scenario: l.Name, Fault: l.fault, Metrics: map[string]float64{},
		Events: map[string]int64{},
	}
}

func (r *record) observe(name string, v float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Metrics[name] = v
}

func (r *record) event(name string, at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Events[name] = at.UnixMilli()
}

func (r *record) finish(path string, err error) error {
	switch {
	case err == nil:
		r.Status = "pass"
	case errors.Is(err, errInvalid):
		r.Status = "invalid"
	case errors.Is(err, errFailed):
		r.Status = "failed"
	default:
		r.Status = "error"
	}
	return errors.Join(err, writeJSON(path, r))
}
