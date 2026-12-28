package biz

import (
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestSecurityWindowValidation(t *testing.T) {
	t.Parallel()
	end := time.Date(2026, 12, 27, 3, 0, 0, 0, time.UTC)
	w := SecurityWindow{TenantID: idgen.New(), BootID: idgen.New(), RequestID: uuid.New(), Start: end.Add(-time.Minute), End: end}
	require.NoError(t, w.validate())
	for _, tc := range []struct {
		name string
		edit func(*SecurityWindow)
	}{
		{"boot", func(w *SecurityWindow) { w.BootID = uuid.Nil }},
		{"tenant", func(w *SecurityWindow) { w.TenantID = uuid.Nil }},
		{"non_random_request", func(w *SecurityWindow) { w.RequestID = idgen.New() }},
		{"duration", func(w *SecurityWindow) { w.End = w.End.Add(time.Second) }},
		{"alignment", func(w *SecurityWindow) { w.Start = w.Start.Add(time.Second); w.End = w.End.Add(time.Second) }},
		{"incomplete_retirement", func(w *SecurityWindow) { w.Retired = true }},
		{"nonzero_retirement", func(w *SecurityWindow) { w.Retired = true; w.Complete = true; w.ShortSessions = 1 }},
		{"negative_auth", func(w *SecurityWindow) { w.AuthFailures = -1 }},
		{"negative_short", func(w *SecurityWindow) { w.ShortSessions = -1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			bad := w
			tc.edit(&bad)
			require.Error(t, bad.validate())
		})
	}
}

func TestMQTTCoverage(t *testing.T) {
	t.Parallel()
	end := time.Date(2026, 12, 27, 3, 0, 0, 0, time.UTC)
	a, b := idgen.New(), idgen.New()
	w := func(id uuid.UUID, age int, n int64) SecurityWindow {
		return SecurityWindow{BootID: id, End: end.Add(-time.Minute * time.Duration(age)), AuthFailures: n, ShortSessions: n / 2, Complete: true}
	}
	fault := w(b, 0, 3)
	fault.Complete = false
	for _, tc := range []struct {
		name           string
		rows           []SecurityWindow
		skip, complete bool
		value          *int64
	}{
		{"no_input", nil, true, false, nil},
		{"outside_window", []SecurityWindow{w(a, -1, 20)}, true, false, nil},
		{"old_gap", []SecurityWindow{w(a, 6, 1)}, false, false, nil},
		{"baseline", []SecurityWindow{w(a, 0, 3)}, false, false, new(int64(3))},
		{"gap", []SecurityWindow{w(a, 2, 0), w(a, 0, 0)}, false, false, new(int64(0))},
		{"restart", []SecurityWindow{w(a, 1, 3), w(b, 0, 4)}, false, false, new(int64(4))},
		{"lost", []SecurityWindow{w(a, 1, 3)}, false, false, nil},
		{"partial", []SecurityWindow{w(a, 1, 1), w(b, 1, 1), w(a, 0, 3)}, false, false, new(int64(3))},
		{"queue_full", []SecurityWindow{w(b, 1, 2), fault}, false, false, new(int64(3))},
		{"overflow", []SecurityWindow{w(a, 1, 1), w(b, 1, 1), w(a, 0, math.MaxInt64), w(b, 0, 1)}, false, false, nil},
		{"normal", []SecurityWindow{w(a, 1, 3), w(a, 0, 2), w(b, 1, 3), w(b, 0, 6)}, false, true, new(int64(8))},
		{"long_lived", []SecurityWindow{w(a, 1, 0), w(a, 2, 0), w(a, 3, 0), w(a, 4, 0), w(a, 5, 0)}, false, false, nil},
		{"retired", []SecurityWindow{{BootID: a, End: end.Add(-time.Minute), Complete: true, Retired: true}, w(a, 2, 0), w(a, 3, 0), w(a, 4, 0), w(a, 5, 0)}, true, false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			samples := mqttSamples(end, tc.rows)
			if tc.skip {
				require.Empty(t, samples)
				return
			}
			require.Len(t, samples, 2)
			assert.Equal(t, SecurityAuth, samples[0].Kind)
			assert.Equal(t, SecurityFlap, samples[1].Kind)
			assert.Equal(t, tc.value, samples[0].Value)
			assert.Equal(t, tc.complete, samples[0].Complete)
			assert.Equal(t, tc.complete, samples[1].Complete)
			assert.Equal(t, end, samples[1].End)
			assert.Equal(t, end.Add(-time.Minute), samples[0].Start)
		})
	}
}
