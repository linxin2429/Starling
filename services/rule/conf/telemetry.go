package conf

import (
	"errors"
	"fmt"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

// Telemetry 决定是否读取遥测日志。启用后仍须由 iotctl 登记来源才会开始处理。
// 登记之后不能只关闭它，否则窗口会漏算日志中的上报，停用时须先更换来源代。
type Telemetry struct {
	Enabled bool `koanf:"enabled"`
	// SourceEpoch 与数据处理链路使用同一个来源代。没有启用时也应设置，服务据此判断旧登记是否已经作废。
	SourceEpoch string `koanf:"source_epoch"`
}

func (t Telemetry) validate(partitions int) error {
	if t.SourceEpoch != "" || t.Enabled {
		epoch, err := idgen.Parse(t.SourceEpoch)
		if err != nil || epoch.Version() != 7 || epoch.String() != t.SourceEpoch {
			return errors.New("rule: telemetry.source_epoch 必须为小写 UUIDv7")
		}
	}
	if !t.Enabled {
		return nil
	}
	if err := mq.CheckTelemetryPartitions(partitions); err != nil {
		return fmt.Errorf("rule: telemetry: %w", err)
	}
	return nil
}
