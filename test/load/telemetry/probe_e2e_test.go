//go:build e2e

package telemetry

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
)

// TestTelemetryProbe 在压测稳态期间运行，步骤见 docs/ops/telemetry-log.md 第 7 节。
func TestTelemetryProbe(t *testing.T) {
	servers, password := os.Getenv("IOT_LOAD_TELEMETRY_SERVERS"), os.Getenv("IOT_NATS_IOTCTL_PASSWORD")
	if servers == "" || password == "" {
		t.Skip("需要 IOT_LOAD_TELEMETRY_SERVERS 和 IOT_NATS_IOTCTL_PASSWORD")
	}
	rate, err := strconv.ParseFloat(setting("IOT_LOAD_TELEMETRY_RATE", "95000"), 64)
	require.NoError(t, err)
	duration, err := time.ParseDuration(setting("IOT_LOAD_TELEMETRY_DURATION", "30m"))
	require.NoError(t, err)

	cfg := mq.DefaultConfig()
	cfg.Servers, cfg.User, cfg.Password = strings.Split(servers, ","), "iotctl", password
	conn, err := mq.Connect(t.Context(), cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close(t.Context())) }()
	// 只读取帧，来源代不参与核对。
	log, err := telemetry.NewLog(conn, "load", "", idgen.New(), cfg.Partitions)
	require.NoError(t, err)

	report, err := Measure(t.Context(), log, clock.Real(), duration)
	raw, encodeErr := json.MarshalIndent(report, "", "  ")
	require.NoError(t, encodeErr)
	t.Logf("%s", raw)
	if path := os.Getenv("IOT_LOAD_TELEMETRY_REPORT"); path != "" {
		require.NoError(t, os.WriteFile(filepath.Clean(path), raw, 0o600))
	}
	require.NoError(t, err)
	require.NoError(t, report.Verdict(rate))
}

func setting(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
