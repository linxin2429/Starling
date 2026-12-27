package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/test/load/pipeline"
)

func TestArchivedStorm(t *testing.T) {
	dir := t.TempDir()
	_, err := archivedStorm(dir, "missing")
	require.ErrorIs(t, err, os.ErrNotExist)
	shard := filepath.Join(dir, "shard-0")
	require.NoError(t, os.Mkdir(shard, 0o700))
	path := filepath.Join(shard, "connections.jsonl.gz")
	require.NoError(t, os.WriteFile(path, []byte("invalid"), 0o600))
	_, err = archivedStorm(dir, "malformed")
	require.Error(t, err)
	var buf bytes.Buffer
	z := gzip.NewWriter(&buf)
	_, err = z.Write([]byte(`{"device_id":"a","event":"down","by":"sim","mode":"reset","t_ms":200}
{"device_id":"a","event":"up","t_ms":900}`))
	require.NoError(t, err)
	require.NoError(t, z.Close())
	require.NoError(t, os.WriteFile(path, buf.Bytes(), 0o600))
	got, err := archivedStorm(dir, "run")
	require.NoError(t, err)
	require.Equal(t, "run", got.Run)
	require.Equal(t, 1, got.Reset)
	require.Equal(t, 1, got.Reconnected)
	require.NoError(t, os.Truncate(path, int64(buf.Len()-2)))
	_, err = archivedStorm(dir, "truncated")
	require.Error(t, err)
}

func TestReadStorm(t *testing.T) {
	input := `{"device_id":"a","event":"up","t_ms":10}
{"device_id":"a","event":"down","by":"remote","t_ms":50}
{"device_id":"a","event":"down","by":"sim","mode":"reset","t_ms":300}
{"device_id":"b","event":"down","by":"sim","mode":"reset","t_ms":200}
{"device_id":"b","event":"up","t_ms":250}
{"device_id":"b","event":"up","t_ms":260}
{"device_id":"a","event":"up","t_ms":410}`
	s, err := readStorm(strings.NewReader(input), "sample")
	require.NoError(t, err)
	require.Equal(t, storm{Run: "sample", Reset: 2, Reconnected: 2, FirstReset: 200, LastReset: 300, FirstUp: 250, LastUp: 410, DrainMS: -1}, s)
	down := `{"device_id":"a","event":"down","by":"sim","mode":"reset","t_ms":30}`
	for name, text := range map[string]string{
		"非法连接记录": `[invalid]`,
		"缺少编号":   `{"t_ms":10}`,
		"重复断开":   down + down,
		"回连过早":   down + `{"device_id":"a","event":"up","t_ms":20}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := readStorm(strings.NewReader(text), "sample")
			require.Error(t, err)
		})
	}
}

func TestVerifyStorm(t *testing.T) {
	phase := stage{Name: "steady", Start: time.UnixMilli(10000), Duration: 30 * time.Minute, Rate: 100}
	s := storm{Reset: 100000, Reconnected: 100000, FirstReset: 20000, LastReset: 80000, FirstUp: 28000, LastUp: 88000}
	prior := sample{MS: 19900, Delivered: 105000}
	busy := sample{MS: 88000, Delivered: 204999, Status: [8]uint64{7: 1}}
	ready := sample{MS: 148000, Delivered: 205000}
	rows := []sample{prior, busy, {MS: 88100, Delivered: 204999}, ready}
	require.NoError(t, s.verify(rows, phase, 100000))
	require.Equal(t, int64(60000), s.DrainMS)
	require.Equal(t, uint64(100000), s.Delivered)
	for name, rows := range map[string][]sample{
		"无基线":     {ready},
		"持续积压":    {prior, busy},
		"消费不足":    {prior, {MS: 88000, Delivered: 204999}},
		"消费计数器清零": {prior, {MS: 88000, Delivered: 100000}},
		"清空过晚":    {prior, {MS: 148001, Delivered: 205000}},
	} {
		t.Run(name, func(t *testing.T) {
			require.Error(t, s.verify(rows, phase, 100000))
		})
	}
	require.Error(t, s.verify(rows, phase, 99999))
	s.FirstUp -= 600
	require.NoError(t, s.verify(rows, phase, 100000))
	s.FirstUp--
	require.ErrorContains(t, s.verify(rows, phase, 100000), "跨度")
	s.FirstUp += 601
	phase.Duration = time.Minute
	require.Error(t, s.verify(rows, phase, 100000))
}

func TestReconnectGuard(t *testing.T) {
	clk := clock.NewFake(time.Unix(1740801600, 0))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := reconnectStorm(ctx, clk, clk.Now().Add(time.Minute), t.TempDir(), pipeline.Fixture{})
	require.ErrorIs(t, err, context.Canceled)
	s, err := reconnectStorm(t.Context(), clk, clk.Now(), t.TempDir(), pipeline.Fixture{})
	require.Error(t, err)
	require.True(t, strings.HasPrefix(s.Run, reconnect+"-"))
}
