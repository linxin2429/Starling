package cli_test

import (
	"path/filepath"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

func TestNATSTelemetry(t *testing.T) {
	t.Parallel()
	const epoch = "0190f3c2-7a4b-7c3d-8e5f-0123456789aa"
	url := mqtest.RunServer(t)
	// 默认预算要能容纳本地全栈的全部流和遥测日志。
	env := []string{
		"IOT_IOTCTL_NATS__SERVERS=" + url, "IOT_IOTCTL_P3__SOURCE_EPOCH=" + epoch,
		"IOT_IOTCTL_P3__SINK_GROUPS=default=0190f3c2-7a4b-7c3d-8e5f-0123456789ab",
		"IOT_IOTCTL_P3__BASELINE_PATH=" + filepath.Join(t.TempDir(), "baseline.json"),
	}
	off := newHarness(t, env...)
	require.Contains(t, off.mustRun("nats", "telemetry", "bootstrap", "--execute"), "跳过引导")
	require.NotContains(t, off.mustRun("nats", "init"), "TELEMETRY")
	require.Contains(t, off.mustFail("nats", "telemetry", "status"), "telemetry.enabled")

	h := newHarness(t, append(slices.Clone(env), "IOT_IOTCTL_TELEMETRY__ENABLED=true", "IOT_IOTCTL_TELEMETRY__LOG_MAX_BYTES=33554432")...)
	out := h.mustRun("nats", "init")
	require.Contains(t, out, "TELEMETRY_RAW_7")
	require.Contains(t, h.mustRun("nats", "status"), "MaxBytes=33554432 subjects=iot.telstd.7", "容量取自配置")

	telemetryCmd := func(args ...string) []string { return append([]string{"nats", "telemetry"}, args...) }
	require.Contains(t, h.mustFail(telemetryCmd("bootstrap")...), "--execute")
	require.Contains(t, h.mustRun(telemetryCmd("register")...), "预览")
	require.Contains(t, h.mustRun(telemetryCmd("status")...), "读者   无")
	require.Contains(t, h.mustRun(telemetryCmd("register", "--execute")...), "已执行 登记读者：data-writer-tdengine,")
	out = h.mustRun(telemetryCmd("status")...)
	require.Contains(t, out, "尚未开始处理")
	require.Contains(t, out, "分区 7 没有处理器")
	require.Contains(t, h.mustFail(telemetryCmd("open", "--all", "--execute")...), "尚未处理分区 0")
	h.mustFail(telemetryCmd("open")...)
	h.mustFail(telemetryCmd("open", "--all", "--partitions", "1")...)
	h.mustFail(telemetryCmd("remove-reader")...)

	nc, err := nats.Connect(url)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	st := telemetry.NewStateFromJS(js, uuid.MustParse(epoch))
	for _, name := range telemetry.RequiredReaders() {
		for p := range 8 {
			at, err := st.ReaderPosition(t.Context(), name, p)
			require.NoError(t, err)
			_, err = st.SaveReaderPosition(t.Context(), name, p, 0, at.Revision)
			require.NoError(t, err)
		}
	}
	_, err = telemetry.NewOwners(st, clock.Real(), "processor-0", 8).Renew(t.Context(), nil)
	require.NoError(t, err)

	require.Contains(t, h.mustRun(telemetryCmd("status")...), "可以打开开关")
	require.Contains(t, h.mustRun(telemetryCmd("open", "--partitions", "0,3")...), "预览（加 --execute 执行） 已打开的分区：无 → 0,3")
	require.Contains(t, h.mustRun(telemetryCmd("open", "--partitions", "0,3", "--execute")...), "已执行 已打开的分区：无 → 0,3")
	require.Contains(t, h.mustRun(telemetryCmd("open", "--partitions", "3", "--execute")...), "没有变化，已打开 0,3")
	require.Contains(t, h.mustFail(telemetryCmd("status", "--require-drained")...), "开关仍打开")
	require.Contains(t, h.mustFail(telemetryCmd("remove-reader", "--reader", "rule-eval", "--execute")...), "开关仍打开")
	require.Contains(t, h.mustRun(telemetryCmd("close", "--partitions", "3", "--execute")...), "0,3 → 0")
	require.Contains(t, h.mustRun(telemetryCmd("bootstrap", "--execute")...), "已打开分区：0")
	require.Contains(t, h.mustRun(telemetryCmd("close", "--all", "--execute")...), "0 → 无")
	h.mustRun(telemetryCmd("status", "--require-drained")...)
	require.Contains(t, h.mustRun(telemetryCmd("remove-reader", "--reader", "rule-eval", "--execute")...), "0 帧没有处理")
}
