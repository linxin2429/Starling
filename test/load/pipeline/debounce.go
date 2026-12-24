package pipeline

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

func (e *experiment) offline(ctx context.Context, at, check time.Time) error {
	if err := waitUntil(ctx, e.clk, check); err != nil {
		return err
	}
	budget, err := e.monitor.degraded(ctx, at, check)
	if err != nil {
		return err
	}
	e.degraded = budget
	if e.l.fault == "valkey" && strings.HasSuffix(budget, "session_read=0") {
		return invalid("停 Valkey 后未观察到会话读取退避耗尽")
	}
	// offline 按检查时刻截取历史，不能用整轮结束后的写入掩盖超时。整轮再查一次重复 mid。
	args := []string{
		"verify", "offline", "--run", e.l.runDir, "--wait", "0s",
		"--fault", e.l.fault, "--degraded", budget, "--at", check.UTC().Format(time.RFC3339Nano),
	}
	if err := e.sim.invoke(ctx, args...); err != nil {
		return err
	}
	if err := os.Rename(filepath.Join(e.l.runDir, "verify-offline.json"),
		filepath.Join(e.l.runDir, "verify-offline-deadline.json")); err != nil {
		return err
	}
	return e.debouncePressure(ctx, at)
}

func (e *experiment) debouncePressure(ctx context.Context, at time.Time) error {
	dir := filepath.Join(e.l.runDir, "shard-0")
	var run struct {
		Products []struct {
			DebounceMS int64 `json:"offline_debounce_ms"`
		} `json:"products"`
	}
	if err := readJSON(filepath.Join(dir, "run.json"), &run); err != nil {
		return err
	}
	if len(run.Products) == 0 {
		return invalid("防抖实验缺少产品清单")
	}
	for _, p := range run.Products {
		if p.DebounceMS != 5000 {
			return invalid("防抖实验要求全部产品使用默认的 5 秒防抖")
		}
	}
	f, err := os.Open(filepath.Clean(filepath.Join(dir, "connections.jsonl")))
	if err != nil {
		return err
	}
	n, readErr := pendingAt(f, at.UnixMilli())
	if err := errors.Join(readErr, f.Close()); err != nil {
		return err
	}
	e.r.observe("debounce.pending", float64(n))
	if n == 0 {
		return invalid("故障注入时没有防抖中的主动断开")
	}
	p := period{"debounce", at.Add(-30 * time.Second).UnixMilli(), at.Add(30 * time.Second).UnixMilli(), true}
	count, err := e.monitor.increase(ctx, p, `iot_processor_debounce_total{result="scheduled"}`)
	if err != nil {
		return err
	}
	e.r.observe("debounce.scheduled", count)
	if count <= 0 {
		return invalid("未观察到防抖定时器登记")
	}
	return nil
}

// 运行中的连接文件每秒刷新一次。忽略尚未写完的末行，仅核对注入前的事件。
func pendingAt(reader io.Reader, at int64) (int, error) {
	r := bufio.NewReader(reader)
	pending := map[string]int64{}
	for {
		line, err := r.ReadBytes('\n')
		if errors.Is(err, io.EOF) {
			return len(pending), nil
		}
		if err != nil {
			return 0, err
		}
		var entry struct {
			ID    string `json:"device_id"`
			MS    int64  `json:"t_ms"`
			Event string `json:"event"`
			By    string `json:"by"`
		}
		if err := json.Unmarshal(line, &entry); err != nil {
			return 0, err
		}
		if entry.MS <= at-5000 || entry.MS > at || entry.ID == "" {
			continue
		}
		if entry.Event == "down" && entry.By == "sim" {
			pending[entry.ID] = entry.MS
		} else if entry.Event == "up" && entry.MS >= pending[entry.ID] {
			delete(pending, entry.ID)
		}
	}
}
