//go:build integration && scriptsoak

package server

import (
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"

	"github.com/linxin2429/Starling/pkg/clock"
)

// TestReplicaSoak 显式启动一次连续内存测试。普通集成测试不会开启长时负载。
func TestReplicaSoak(t *testing.T) {
	cfg, err := parseSoak(os.Getenv)
	require.NoError(t, err)
	if deadline, ok := t.Deadline(); ok {
		require.Greater(t, clock.Real().Until(deadline), cfg.duration+2*time.Minute,
			"go test -timeout 需要覆盖负载和容器启停，请为 24 小时测试设置 -timeout=25h")
	}
	progress := &soakProgress{t: t, seen: make(map[string]bool)}
	out := measureReplica(t, buildReplica(t), replicaSpec{
		name: "TestReplicaSoakProfile", cores: cfg.cores, timeout: cfg.duration + time.Minute,
		env: cfg.env(), consumer: progress,
	})
	// 在线转发会定期重连。用容器完整日志补齐重连间隙未收到的点，再核对采样数。
	progress.report(out)
	require.Equal(t, int(cfg.duration/cfg.interval)+1, strings.Count(out, "SOAK_SAMPLE "))
	require.Contains(t, out, "SOAK_SUMMARY ")
}

type soakProgress struct {
	t    *testing.T
	mu   sync.Mutex
	seen map[string]bool
}

// Accept 在测试进行中展示样本。只接收定量结果，避免把服务日志和请求内容带到测试报告中。
func (p *soakProgress) Accept(line testcontainers.Log) {
	p.report(string(line.Content))
}

func (p *soakProgress) report(text string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for line := range strings.Lines(text) {
		_, record, ok := strings.Cut(line, "SOAK_")
		if !ok {
			continue
		}
		record = strings.TrimSpace(record)
		if !p.seen[record] {
			p.t.Log("SOAK_" + record)
			p.seen[record] = true
		}
	}
}

func TestSoakProgress(t *testing.T) {
	const first = "profile.go:1: SOAK_SAMPLE {\"index\":0}\n"
	p := &soakProgress{t: t, seen: make(map[string]bool)}
	p.Accept(testcontainers.Log{Content: []byte(first)})
	p.report("=== RUN\n" + first + "profile.go:2: SOAK_SAMPLE {\"index\":1}\n")
	require.Len(t, p.seen, 2)
}
