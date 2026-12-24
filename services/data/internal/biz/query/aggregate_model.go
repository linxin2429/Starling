package query

import (
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// Function 的编号与北向聚合函数一致。
type Function int32

// 支持的窗口聚合函数。
const (
	Average Function = iota + 1
	Minimum
	Maximum
	Sum
	Count
	First
	Last
	TimeWeighted
	Spread
	Difference
)

// Fill 控制空窗口的输出，零值同 None。
type Fill int32

// 窗口填充方式。
const (
	None Fill = iota + 1
	Null
	Previous
	Next
	Linear
)

// AggregateRequest 按指定产品下的设备、属性、函数获得窗口序列。
type AggregateRequest struct {
	Actor     Actor
	ProductID uuid.UUID
	DeviceIDs []uuid.UUID
	Paths     []string
	Functions []Function
	Range
	Interval time.Duration
	TimeZone string
	Fill     Fill
}

// AggregateRead 描述单库的一个属性列与所需的统计量。
type AggregateRead struct {
	TenantID, ProductID uuid.UUID
	DeviceIDs           []uuid.UUID
	Database            route.Database
	Column              schema.Field
	Functions           []Function
	Range
	Interval, Offset time.Duration
	Windows          int
}

// Bucket 是数据库统计的有值窗口，保留首末采样时间以便跨库归并。
type Bucket struct {
	DeviceID              uuid.UUID
	TS                    int64
	Count                 int64
	Sum, TWA              float64
	Min, Max, First, Last any
	FirstTS, LastTS       int64
}

// Series 的 Samples 按窗口起始时刻升序排列。
type Series struct {
	DeviceID uuid.UUID
	Path     string
	Function Function
	Samples  []Sample
}
