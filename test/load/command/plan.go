// Command 是 C9 本机下行专项。驱动端和每个签名客户端使用同一个静态可执行文件。
// 所有连接与凭据均限于 SIM-6 创建的独立压测项目。
package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
)

const (
	scenario  = "p2-command"
	reconnect = "p2-reconnect-storm"
	clients   = 8
	perClient = 64
)

type stage struct {
	Name     string
	Rate     int
	Duration time.Duration
	Start    time.Time
}

func (s stage) end() time.Time { return s.Start.Add(s.Duration) }
func (s stage) count() int     { return int(s.Duration/time.Second) * s.Rate }
func (s stage) at(index int) time.Time {
	return s.Start.Add(time.Duration(index) * time.Second / time.Duration(s.Rate))
}

// 请求按全局序号交错分配到各应用，确保每个应用都发出三种指令。
func (s stage) method(i int) string {
	switch s.Name {
	case "timeout":
		return "count"
	case "sync":
		return "echo"
	}
	switch i % 5 {
	case 3:
		return "slow"
	case 4:
		return "echo"
	default:
		return "set"
	}
}

// 同步专项测设备立即应答，稳态和峰值采用 60/20/20。单独的超时段核对 33 秒的网关预算。
func schedule(start time.Time, quick bool) []stage {
	out := []stage{
		{Name: "sync", Rate: 100, Duration: time.Minute},
		{Name: "steady", Rate: 100, Duration: 30 * time.Minute},
		{Name: "peak", Rate: 1000, Duration: 5 * time.Minute},
		{Name: "timeout", Rate: 32, Duration: time.Minute},
	}
	for i := range out {
		if quick {
			out[i].Duration = 5 * time.Second
			out[i].Rate = 16
		}
		out[i].Start = start
		start = out[i].end().Add(5 * time.Second)
	}
	return out
}

func waitUntil(ctx context.Context, clk clock.Clock, at time.Time) error {
	if d := clk.Until(at); d > 0 {
		timer := clk.NewTimer(d)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C():
		}
	}
	return ctx.Err()
}

type outcome struct {
	Method    string
	ElapsedUS int64
	Problem   string
}

type latency struct {
	Count  int     `json:"count"`
	P99MS  float64 `json:"p99_ms"`
	P999MS float64 `json:"p999_ms"`
	MaxMS  float64 `json:"max_ms"`
}

// 延迟按逐请求原始样本计算，避免把多个发送方各自的分位值平均。
func quantiles(values []int64) latency {
	n := len(values)
	if n == 0 {
		return latency{}
	}
	slices.Sort(values)
	at := func(q float64) float64 { return float64(values[int(math.Ceil(q*float64(n)))-1]) / 1000 }
	return latency{Count: n, P99MS: at(.99), P999MS: at(.999), MaxMS: at(1)}
}

type measurements struct {
	Phase      string         `json:"phase"`
	Planned    int            `json:"planned"`
	Requests   int            `json:"requests"`
	Methods    map[string]int `json:"methods"`
	Failures   map[string]int `json:"failures"`
	RPC        latency        `json:"rpc"`
	All        latency        `json:"all"`
	MaxErrorMS float64        `json:"max_timeout_error_ms,omitempty"`
}

func summarize(s stage, results []outcome) (measurements, error) {
	m := measurements{
		Phase: s.Name, Planned: s.count(), Failures: make(map[string]int), Methods: make(map[string]int),
	}
	all := make([]int64, 0, len(results))
	syncCalls := make([]int64, 0, len(results))
	for _, o := range results {
		if o.Method != "" {
			m.Requests++
			m.Methods[o.Method]++
		}
		if o.Problem != "" {
			m.Failures[o.Problem]++
			continue
		}
		all = append(all, o.ElapsedUS)
		if o.Method == "count" {
			m.MaxErrorMS = max(m.MaxErrorMS, math.Abs(float64(o.ElapsedUS)/1000-30000))
		}
		if o.Method == "echo" || o.Method == "count" {
			syncCalls = append(syncCalls, o.ElapsedUS)
		}
	}
	m.RPC, m.All = quantiles(syncCalls), quantiles(all)
	return m, m.check(s)
}

func (m measurements) check(s stage) error {
	want := make(map[string]int)
	for i := range m.Planned {
		want[s.method(i)]++
	}
	switch {
	case m.Requests != m.Planned:
		return fmt.Errorf("%s 实际发出 %d/%d 次请求，负载不完整", m.Phase, m.Requests, m.Planned)
	case len(m.Failures) > 0:
		return fmt.Errorf("%s 北向调用失败 %v", m.Phase, m.Failures)
	case m.All.Count != m.Planned || !maps.Equal(want, m.Methods):
		return fmt.Errorf("%s 请求组成不符，期望 %v，实际 %v", m.Phase, want, m.Methods)
	case m.Phase == "sync" && m.RPC.P99MS >= 300:
		return errors.New("设备立即应答时同步指令 P99 未低于 300 ms")
	case m.Phase == "timeout" && (m.MaxErrorMS >= 200 || m.RPC.P999MS >= 33000):
		return errors.New("超时误差达到 200 ms 或 P99.9 超出网关预算")
	}
	return nil
}
