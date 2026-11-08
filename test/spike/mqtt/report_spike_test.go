//go:build spike

package mqttspike

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// report 汇总各验证用例的结果表（Markdown），用例结束时写入测试日志，并追加到 IOT_SPIKE_MQTT_REPORT 指定的文件。
type report struct {
	mu       sync.Mutex
	sections map[string][]string
}

var spikeReport = &report{sections: map[string][]string{}}

// section 写入一个小节（标题 + Markdown 行），同名小节覆盖。
func (r *report) section(t testing.TB, title string, lines []string) {
	t.Helper()
	r.mu.Lock()
	r.sections[title] = lines
	r.mu.Unlock()
	t.Logf("\n### %s\n\n%s\n", title, strings.Join(lines, "\n"))
	path := os.Getenv(reportEnv)
	if path == "" {
		return
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Errorf("写报告: %v", err)
		return
	}
	defer f.Close()
	_, _ = fmt.Fprintf(f, "\n### %s\n\n%s\n", title, strings.Join(lines, "\n"))
}

// percentile 返回已排序样本的 p 分位（0～100）。
func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p / 100)
	return sorted[idx]
}

// summarize 排序样本并返回 p50 / p99 / max。
func summarize(samples []time.Duration) (p50, p99, maxv time.Duration) {
	slices.Sort(samples)
	if len(samples) == 0 {
		return 0, 0, 0
	}
	return percentile(samples, 50), percentile(samples, 99), samples[len(samples)-1]
}

// ms 以毫秒格式化时长（保留两位小数）。
func ms(d time.Duration) string { return fmt.Sprintf("%.2f", float64(d.Microseconds())/1000) }
