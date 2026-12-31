package conf

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestTelemetryConfig(t *testing.T) {
	c := freshConfig(t, "eval")
	require.False(t, c.Telemetry.Enabled, "默认关闭")
	require.NoError(t, c.Validate())
	c.Telemetry.Enabled = true
	require.ErrorContains(t, c.Validate(), "source_epoch", "启用后必须指定来源代")
	c.Telemetry.SourceEpoch = idgen.NewString()
	require.NoError(t, c.Validate())
	c.Telemetry.Enabled = false
	require.NoError(t, c.Validate(), "停用后保留来源代，用来判断旧登记是否作废")
	c.Telemetry.SourceEpoch = "OLD"
	require.ErrorContains(t, c.Validate(), "source_epoch", "没有启用也要校验格式")
	c.Telemetry = Telemetry{Enabled: true, SourceEpoch: idgen.NewString()}
	c.NATS.Partitions = 513
	require.ErrorContains(t, c.Validate(), "512", "来源分区 P～2P−1 须小于 1024")
}
