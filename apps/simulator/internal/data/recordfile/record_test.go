package recordfile

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
	"github.com/linxin2429/Starling/pkg/clock"
)

func spec(shard string) *ledger.Run {
	return &ledger.Run{
		ID: "run", Shard: shard, Version: "dev", StartMS: 1000, EndMS: 61000, Digest: "sha", Devices: 1,
		Phases: []scenario.Period{{Name: "measure", StartMS: 2000, EndMS: 61000, Measure: true}},
	}
}

func write(t *testing.T, path string, run *ledger.Run) {
	t.Helper()
	w, err := Begin(path, run, clock.Real())
	require.NoError(t, err)
	w.Connection(ledger.Connection{Event: "up", DeviceID: run.Shard, MS: 1001})
	d := ledger.NewDevice("d", "tenant", "p", 1000, 61000, false)
	d.Receive("call", "mid", 1002)
	stats := ledger.NewStats(run, []string{"a"})
	stats.Check("online", true)
	stats.Check("clock", true)
	stats.Samples = append(stats.Samples, ledger.Sample{ID: "id"})
	report := stats.Close()
	require.NoError(t, w.Finish(run, &report, stats, []*ledger.Device{d}))
	require.NoError(t, w.Close())
}

func TestMerge(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "run")
	_, err := Open(path, true)
	require.Error(t, err)
	write(t, dir, spec("0/2"))
	_, err = Open(path, false)
	require.Error(t, err)
	write(t, dir, spec("1/2"))
	r, err := Open(path, false)
	require.NoError(t, err)
	defer r.Close()
	require.Len(t, r.Runs, 2)
	c, err := r.Connections()
	require.NoError(t, err)
	require.Len(t, c, 2)
	u, err := r.Uplinks()
	require.NoError(t, err)
	require.Len(t, u, 4)
	d, err := r.Downlinks()
	require.NoError(t, err)
	require.Len(t, d, 2)
	s, err := r.Samples()
	require.NoError(t, err)
	require.Len(t, s, 2)
	require.Error(t, r.SaveVerification("bad/path", nil))
	require.NoError(t, r.SaveVerification("presence", conclusion{ExitCode: new(0)}))
	p, err := r.Report()
	require.NoError(t, err)
	require.True(t, p.Valid)
	require.Equal(t, 2, p.Devices)
	require.Contains(t, p.Verify, "presence")
	require.NoError(t, r.SaveVerification("latest", conclusion{ExitCode: new(3)}))
	require.NoError(t, readJSON(r.root, "report.json", &p))
	require.Equal(t, 3, p.Verify["latest"])
	entries, err := os.ReadDir(filepath.Join(path, "shard-0"))
	require.NoError(t, err)
	require.Len(t, entries, 8)
	for _, e := range entries {
		info, statErr := e.Info()
		require.NoError(t, statErr)
		require.Equal(t, os.FileMode(0o600), info.Mode())
	}
	r.Runs[1].Digest = "mismatch"
	_, err = r.Report()
	require.Error(t, err)
	require.NoError(t, writeJSON(r.root, "shard-1/run.json", r.Runs[1]))
	_, err = Open(path, false)
	require.Error(t, err)
}

func TestLiveAndPartial(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "run")
	clk := clock.NewFake(time.Unix(0, 0))
	_, err := Begin(dir, spec("bad"), clk)
	require.Error(t, err)
	w, err := Begin(dir, spec("0/1"), clk)
	require.NoError(t, err)
	_, err = Begin(dir, spec("0/1"), clk)
	require.Error(t, err)
	require.Error(t, w.Finish(spec("0/1"), nil, nil, nil))
	_, err = Open(path, false)
	require.Error(t, err)
	r, err := Open(path, true)
	require.NoError(t, err)
	defer r.Close()
	require.Eventually(t, func() bool { return clk.Waiters() > 0 }, 2*time.Second, time.Millisecond)
	w.Connection(ledger.Connection{Event: "up", DeviceID: "d"})
	clk.Advance(time.Second)
	require.Eventually(t, func() bool {
		c, e := r.Connections()
		return e == nil && len(c) == 1
	}, 2*time.Second, time.Millisecond)
	require.NoError(t, w.Close())
	f, err := os.OpenFile(filepath.Join(path, "shard-0", "connections.jsonl"), os.O_APPEND|os.O_WRONLY, 0o600)
	require.NoError(t, err)
	_, err = f.WriteString("{")
	require.NoError(t, err)
	require.NoError(t, f.Close())
	records, err := r.Connections()
	require.NoError(t, err)
	require.Len(t, records, 1)
	_, err = r.Report()
	require.Error(t, err)
	_, err = r.Samples()
	require.Error(t, err)
	var rows []ledger.Sample
	require.Error(t, scan(strings.NewReader("{\n"), true, &rows))
	require.ErrorIs(t, scan(strings.NewReader("{"), false, &rows), io.ErrUnexpectedEOF)
}

func TestAtomicFailure(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	require.NoError(t, err)
	defer root.Close()
	failure := errors.New("failed")
	require.ErrorIs(t, atomicWrite(root, "test", func(io.Writer) error { return failure }), failure)
	_, err = Open(dir, false)
	require.Error(t, err)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries)
}
