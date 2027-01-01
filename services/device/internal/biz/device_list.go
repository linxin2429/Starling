package biz

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/protocol/dsl"
)

// DSL 列表与截断计数（设计 D15、D16、第 5.5.5 节）：范围查询只用查询池（语句超时 query.statement_timeout）与按租户的并发
// （QueryLimiter，本租户超出返回 RATE_LIMITED）；条件与数据范围以 AND 连接，DSL 不能放宽范围；total_size 最多数到 100000。

// MaxCountedDevices 是列表 total_size 的计数上限：超过时截断（D15）。
const MaxCountedDevices = 100000

// DeviceListInput 是 ListDevices 的输入。
type DeviceListInput struct {
	TenantID uuid.UUID
	// Filter 为 ParseFilter 的结果；nil 表示不过滤。
	Filter *dsl.Filter
	// After 为键集游标；nil 表示从头开始。
	After *DeviceCursor
	// Offset 为游标之后再跳过的条数（skip）。
	Offset int64
	// Limit 为读取的条数（页大小 + 1）。
	Limit int32
	// Ascending 为 true 时按 create_time 升序。
	Ascending bool
}

// DeviceList 是列表结果。
type DeviceList struct {
	Devices []*Device
	// Total 为满足条件的设备数，最多为 MaxCountedDevices；Truncated 为 true 表示实际数量更多。
	Total     int64
	Truncated bool
}

// ParseFilter 按设备字段白名单解析条件（ParseDeviceFilter），被拒时计入 iot_device_filter_rejections_total。
func (uc *DeviceUsecase) ParseFilter(src string) (*dsl.Filter, error) {
	f, err := ParseDeviceFilter(src)
	uc.countFilterRejection(err)
	return f, err
}

// countFilterRejection 在 err 为被拒的 DSL 时计数。
func (uc *DeviceUsecase) countFilterRejection(err error) {
	var de *dsl.Error
	if errors.As(err, &de) {
		uc.d.Metrics.FilterRejected(de.Rule)
	}
}

// List 分页列出调用方数据范围内满足条件的设备，并给出截断计数：展开调用方范围 → 按租户的并发名额 → 查询池的快照事务内
// 解析 DSL 引用（group、product_key）、读取一页并计数。语句超时返回 ErrTimeout 并计数（StatementTimedOut）。
func (uc *DeviceUsecase) List(ctx context.Context, in DeviceListInput) (*DeviceList, error) {
	scope, err := uc.callerScope(ctx)
	if err != nil {
		return nil, err
	}
	release, err := uc.d.QueryLimiter.Acquire(ctx, in.TenantID, QueryOpList)
	if err != nil {
		return nil, err
	}
	defer release()
	out := &DeviceList{}
	err = uc.d.QueryTx.InSnapshot(ctx, in.TenantID, func(ctx context.Context) error {
		filter, err := ResolveDeviceFilter(ctx, uc.d.FilterRefs, in.TenantID, in.Filter)
		if err != nil {
			return err
		}
		q := DeviceQuery{
			Filter: filter, Scope: scope, After: in.After, Ascending: in.Ascending, Offset: in.Offset, Limit: in.Limit,
		}
		if out.Devices, err = uc.d.Queries.ListDevices(ctx, in.TenantID, q); err != nil {
			return err
		}
		n, err := uc.d.Queries.CountDevices(ctx, in.TenantID, filter, scope, MaxCountedDevices)
		if err != nil {
			return err
		}
		out.Total, out.Truncated = min(n, MaxCountedDevices), n > MaxCountedDevices
		for _, row := range out.Devices {
			row.filterGateway(scope)
		}
		return nil
	})
	if err != nil {
		uc.countFilterRejection(err)
		if StatementTimedOut(ctx, err) {
			uc.d.Metrics.QueryTimedOut(QueryTimeoutList)
			return nil, ErrTimeout.WithCause(err)
		}
		return nil, err
	}
	return out, nil
}

// PostgreSQL 语句被取消的 SQLSTATE 与 pkg/db.MapError 写入的 metadata 键（与 db.SQLStateQueryCanceled、db.MetaSQLState
// 相同；biz 不能引用 pkg/db，LAY-22）。
const (
	sqlStateQueryCanceled = "57014"
	metaSQLState          = "sqlstate"
)

// StatementTimedOut 判断范围查询的失败是否为查询池的语句超时：错误带 SQLSTATE 57014，且请求自身的 ctx 未结束。
// 请求截止或取消（含在查询池排队等连接时到期）也会映射为 TIMEOUT / CANCELED，甚至因 pgx 发出取消请求而带 57014，
// 它们不是本租户的慢查询，不计入 iot_device_query_timeouts_total，原样返回。
func StatementTimedOut(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	var xe *errorx.Error
	return errors.As(err, &xe) && xe.Reason() == errorx.ReasonTimeout &&
		xe.Metadata()[metaSQLState] == sqlStateQueryCanceled
}
