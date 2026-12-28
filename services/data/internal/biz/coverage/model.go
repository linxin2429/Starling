// Package coverage 定义时序数据可证明的连续区间、连接基线与规则读取边界。
package coverage

import (
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/data/internal/biz/route"
)

// 原始属性、事件、合格镜像和连接状态的来源标识。事件沿用普通路由的保留边界。
const (
	Raw    = "raw"
	Event  = "event"
	Mirror = "mirror"
	Status = "status"
)

// Selection 是导出任务固定的设备集合和全部物理属性路径，整批共用主库事务。
type Selection struct {
	Devices []uuid.UUID
	Paths   []string
}

// Request 表示一次覆盖核实。查询连接前缀须给设备及经主库核实的创建时间。
type Request struct {
	TenantID, ProductID, DeviceID uuid.UUID
	Source, Path                  string
	ModelVersion                  int64
	Start, End, CreatedAt         time.Time
	Selection                     *Selection
}

// Prefix 为不含 CutAt 的连接前缀。最大连接代与其证据过期时间分别处理。
type Prefix struct {
	Verified              bool
	CutAt, EffectiveAt    time.Time
	Epoch, Rank, Revision int64
}

// Snapshot 包含一次核实的下界和修订。读前后必须重新核对同一范围。
type Snapshot struct {
	CompleteFrom                                     time.Time
	Revision, RouteRevision, ModelVersion, RepairSeq int64
	Epoch                                            uuid.UUID
	Databases                                        []route.Database
	Prefix                                           Prefix
}

// Read 是分片、重投及跨设备共享的读取轮次。授权更正必须另开新轮次。
type Read struct {
	TenantID, BindingID, VersionID, OccurrenceID, ReadID uuid.UUID
	Correction                                           bool
	Start, End                                           time.Time
}

// Boundary 锁定一轮初算或更正的实际 UPLINK 序号，按原始上行分区索引。
type Boundary struct {
	Epoch, CheckpointID uuid.UUID
	Uplink              []int64
	CutAt               time.Time
}
