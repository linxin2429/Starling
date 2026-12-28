package server

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

func TestInspectionPrefixOptions(t *testing.T) {
	opts := prefixOptions{
		tenant: idgen.NewString(), epoch: idgen.NewString(), checkpoint: idgen.NewString(),
		devices: []string{idgen.NewString(), idgen.NewString()}, quiesced: true,
	}
	r, err := opts.parse()
	require.NoError(t, err)
	require.Equal(t, opts.tenant, r.TenantID.String())
	require.Equal(t, opts.epoch, r.SourceEpoch.String())
	require.Equal(t, opts.checkpoint, r.CheckpointID.String())
	require.Len(t, r.DeviceIDs, 2)
	_, err = runPrefixRepair(t.Context(), &conf.Config{Units: []string{conf.UnitWriter}}, r)
	require.Error(t, err)
	opts.quiesced = false
	_, err = opts.parse()
	require.Error(t, err)
	opts.quiesced = true
	opts.devices = []string{uuid.NewString()}
	_, err = opts.parse()
	require.Error(t, err)
	opts.devices = []string{"*"}
	_, err = opts.parse()
	require.Error(t, err)
	cmd := PrefixRepairCommand()
	cmd.SilenceErrors, cmd.SilenceUsage = true, true
	cmd.SetArgs([]string{"--tenant", opts.tenant})
	require.Error(t, cmd.ExecuteContext(t.Context()))
}

func TestInspectionPrefixConfig(t *testing.T) {
	// 命令缺少继承的配置标志、配置损坏或重复设备时都应在打开连接前退出。
	config := filepath.Join(t.TempDir(), "broken.yaml")
	require.NoError(t, os.WriteFile(config, []byte("units: ["), 0o600))
	device := idgen.NewString()
	args := []string{
		"--tenant", idgen.NewString(), "--source-epoch", idgen.NewString(), "--checkpoint", idgen.NewString(),
		"--device", device, "--quiesced",
	}
	for _, tc := range []struct {
		name   string
		config bool
		extra  []string
	}{
		{"missing-flag", false, nil},
		{"invalid-yaml", true, nil},
		{"duplicate", true, []string{"--device", device}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := PrefixRepairCommand()
			cmd.SilenceErrors, cmd.SilenceUsage = true, true
			if tc.config {
				cmd.Flags().String("config", config, "测试配置")
			}
			cmd.SetArgs(append(args, tc.extra...))
			require.Error(t, cmd.ExecuteContext(t.Context()))
		})
	}
}

func TestInspectionCheckpointStandby(t *testing.T) {
	w, clk := rollupWiring(t)
	m, err := newWriterMetrics(w.app.Metrics())
	require.NoError(t, err)
	loop := checkpointLoop{app: w.app, unit: &writerUnit{metrics: m}}
	m.Checkpoint(false, 45*time.Second)
	m.Missing("events", 27)
	// PG 恢复后本机未持有租约，从主库读到可用截点；缺号只取持租者的值。
	loop.metrics(&coverage.Round{Latest: clk.Now().Add(-2 * time.Second)})
	all, err := w.app.Metrics().Gather()
	require.NoError(t, err)
	values := map[string]float64{}
	for _, family := range all {
		for _, point := range family.Metric {
			if point.Gauge != nil {
				values[family.GetName()] += point.Gauge.GetValue()
			}
		}
	}
	require.Equal(t, 2.0, values["iot_data_ingest_checkpoint_age_seconds"])
	require.Equal(t, 1.0, values["iot_data_ingest_checkpoint_ready"])
	require.Zero(t, values["iot_data_ingest_missing_sequences"])
}
