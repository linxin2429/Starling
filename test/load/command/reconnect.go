package main

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/test/load/pipeline"
)

type storm struct {
	Run         string `json:"run"`
	Reset       int    `json:"reset"`
	Reconnected int    `json:"reconnected"`
	FirstReset  int64  `json:"first_reset_ms"`
	LastReset   int64  `json:"last_reset_ms"`
	FirstUp     int64  `json:"first_up_ms"`
	LastUp      int64  `json:"last_up_ms"`
	DrainMS     int64  `json:"drain_ms"`
	Delivered   uint64 `json:"status_delivered"`
}

// 复用完整的 SIM-6 重连场景。它与 100/s 稳态下发并行，按实际最后一次重新上线计算清空耗时。
func reconnectStorm(ctx context.Context, clk clock.Clock, start time.Time, root string, f pipeline.Fixture,
) (storm, error) {
	if err := waitUntil(ctx, clk, start); err != nil {
		return storm{}, err
	}
	runID := reconnect + "-" + idgen.Compact(idgen.New())
	dir := filepath.Join(root, "tmp", "load", runID)
	//nolint:gosec // G204 仅执行仓库 bin/simulator，场景及配置均来自 pipeline.Prepare。
	cmd := exec.CommandContext(ctx, filepath.Join(root, "bin", "simulator"), "--config", f.ConfigPath,
		"run", "--scenario", f.ScenarioPath, "--run-id", runID)
	cmd.Dir = root
	cmd.Env = append([]string{"TMPDIR=" + filepath.Dir(dir)}, f.Env...)
	cmd.Stdout = os.Stderr
	cmd.Stderr = os.Stderr
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 10 * time.Second
	if err := cmd.Run(); err != nil {
		return storm{Run: runID}, fmt.Errorf("SIM-6 重连场景: %w", err)
	}
	return archivedStorm(dir, runID)
}

func archivedStorm(dir, runID string) (storm, error) {
	file, err := os.Open(filepath.Clean(filepath.Join(dir, "shard-0", "connections.jsonl.gz")))
	if err != nil {
		return storm{Run: runID}, err
	}
	defer file.Close()
	reader, err := gzip.NewReader(file)
	if err != nil {
		return storm{Run: runID}, err
	}
	defer reader.Close()
	return readStorm(reader, runID)
}

type event struct {
	ID    string `json:"device_id"`
	MS    int64  `json:"t_ms"`
	Event string `json:"event"`
	By    string `json:"by"`
	Mode  string `json:"mode"`
}

func readStorm(r io.Reader, id string) (storm, error) {
	s := storm{Run: id, DrainMS: -1}
	down := make(map[string]int64)
	decoder := json.NewDecoder(r)
	for {
		var e event
		if err := decoder.Decode(&e); err != nil {
			if errors.Is(err, io.EOF) {
				return s, nil
			}
			return s, errors.New("重连场景连接记录无效")
		}
		if e.ID == "" || e.MS <= 0 {
			return s, errors.New("连接记录缺少设备或时间")
		}
		if err := s.record(down, e); err != nil {
			return s, err
		}
	}
}

// 首次重新上线后将设备保留为零值，以便发现意外的二次故障注入。
func (s *storm) record(down map[string]int64, e event) error {
	switch {
	case e.Event == "down" && e.By == "sim" && e.Mode == "reset":
		if _, ok := down[e.ID]; ok {
			return errors.New("同一设备重复注入 reset")
		}
		if s.Reset == 0 || e.MS < s.FirstReset {
			s.FirstReset = e.MS
		}
		s.LastReset = max(s.LastReset, e.MS)
		down[e.ID] = e.MS
		s.Reset++
	case e.Event == "up" && down[e.ID] > 0:
		if e.MS < down[e.ID] {
			return errors.New("设备重连早于断开")
		}
		if s.Reconnected == 0 || e.MS < s.FirstUp {
			s.FirstUp = e.MS
		}
		s.LastUp = max(s.LastUp, e.MS)
		down[e.ID] = 0
		s.Reconnected++
	}
	return nil
}

func (s *storm) drain(rows []sample, want uint64) {
	s.DrainMS, s.Delivered = -1, 0
	var before uint64
	var recorded bool
	for i := range rows {
		r := &rows[i]
		if r.MS < s.FirstReset {
			before, recorded = r.Delivered, true
		}
		if r.MS >= s.LastUp && r.total() == 0 && recorded && r.Delivered >= before {
			s.DrainMS = r.MS - s.LastUp
			s.Delivered = r.Delivered - before
			if s.Delivered >= want {
				break
			}
		}
	}
}

func (s *storm) verify(rows []sample, steady stage, want int) error {
	if s.Reset != want || s.Reconnected != want || s.FirstReset < steady.Start.UnixMilli() ||
		s.LastUp+60000 > steady.end().UnixMilli() {
		return fmt.Errorf("稳态内重连规模不符，断开 %d，恢复 %d，期望 %d", s.Reset, s.Reconnected, want)
	}
	s.drain(rows, uint64(max(want, 0)))
	if s.DrainMS < 0 || s.DrainMS > 60000 {
		return errors.New("重连后 command-status 未在 60 秒内清空")
	}
	if s.Delivered < uint64(max(want, 0)) {
		return errors.New("command-status 实际消费不足以覆盖重连设备")
	}
	// 断开按 60 秒均匀发起，重连时刻带有毫秒级抖动，误差与其他负载判据同为 1%。
	if s.LastUp-s.FirstUp > 60600 {
		return fmt.Errorf("实际重连跨度 %d ms 超过 60 秒的 1%% 误差，G8 压力未达标", s.LastUp-s.FirstUp)
	}
	return nil
}
