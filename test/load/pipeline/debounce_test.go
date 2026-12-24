package pipeline

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func sampleDebounce(t *testing.T, e *experiment, at time.Time) {
	t.Helper()
	dir := filepath.Join(e.l.runDir, "shard-0")
	require.NoError(t, writeJSON(filepath.Join(dir, "run.json"), map[string]any{
		"products": []map[string]int{{"offline_debounce_ms": 5000}},
	}))
	body, err := json.Marshal(map[string]any{
		"device_id": "d", "event": "down", "by": "sim", "t_ms": at.UnixMilli() - 1,
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "connections.jsonl"), append(body, '\n'), 0o600))
}

func TestDebouncingAtInjection(t *testing.T) {
	n, err := pendingAt(strings.NewReader(`{"device_id":"active","event":"down","t_ms":8000,"by":"sim"}
{"device_id":"active","event":"up","t_ms":10001}
{"device_id":"expired","event":"down","t_ms":5000,"by":"sim"}
{"device_id":"reconnected","event":"down","t_ms":9000,"by":"sim"}
{"device_id":"reconnected","event":"up","t_ms":9900}
{"device_id":"unexpected","event":"down","t_ms":9999,"by":"platform"}
{"device_id":"later","event":"down","t_ms":11000,"by":"sim"}
{"device_id":"partial"`), 10000)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	_, err = pendingAt(strings.NewReader("bad\n"), 10000)
	require.Error(t, err)
}

func TestDebounceScrapeCoverage(t *testing.T) {
	for _, raw := range []string{
		`[[95,"1"],[130,"2"],[166,"3"],[180,"4"]]`,
		`[[95,"1"],[125,"2"],[155,"3"]]`,
		`[[95,"1"],[125,"2"],[155,"3"],[181,"4"]]`,
		`[[95,"1"],[125,"2"],[124,"3"],[155,"4"],[180,"4"]]`,
	} {
		var samples [][]json.RawMessage
		require.NoError(t, json.Unmarshal([]byte(raw), &samples))
		_, err := counterDelta(samples, time.Unix(100, 0), time.Unix(180, 0))
		require.ErrorIs(t, err, errInvalid)
	}
}

func TestMissingDebouncePressure(t *testing.T) {
	e, _ := timedFault(t, debounce)
	ctx := t.Context()
	at := e.clk.Now()
	path := filepath.Join(e.l.runDir, "shard-0", "run.json")
	require.ErrorIs(t, e.debouncePressure(ctx, at), errInvalid)
	require.NoError(t, writeJSON(path, map[string]any{"products": []map[string]int{{"offline_debounce_ms": 0}}}))
	require.ErrorIs(t, e.debouncePressure(ctx, at), errInvalid)
	sampleDebounce(t, e, at)
	require.ErrorIs(t, e.debouncePressure(ctx, at.Add(5*time.Second)), errInvalid)
	e.monitor = promMonitor(t, func(string, string) string { return "0" })
	require.ErrorIs(t, e.debouncePressure(ctx, at), errInvalid)
	e.monitor = promMonitor(t, func(string, string) string { return "NaN" })
	require.ErrorIs(t, e.debouncePressure(ctx, at), errInvalid)
	require.ErrorIs(t, e.offline(ctx, at, at), errInvalid)
	require.NoError(t, os.Remove(path))
	require.ErrorIs(t, e.debouncePressure(ctx, at), os.ErrNotExist)
}

func TestValkeyMustExhaustReadRetries(t *testing.T) {
	e, _ := timedFault(t, debounce)
	e.l.fault = "valkey"
	at := e.clk.Now()
	e.monitor = testMonitor(t, func(w http.ResponseWriter, _ *http.Request) {
		_, err := io.WriteString(w, `{"status":"success","data":{"result":[
			{"metric":{"instance":"first"},"values":[[999,"0"],[1010,"0"]]},
			{"metric":{"instance":"second"},"values":[[999,"0"],[1010,"0"]]}]}}`)
		assert.NoError(t, err)
	})
	require.ErrorContains(t, e.offline(t.Context(), at, at.Add(10*time.Second)), "会话读取")
}
