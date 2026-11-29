package biz

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/idgen"
)

// 本文件实现审计日志查询 AuditService.GetAuditLog / ListAuditLogs（设计第 6.7、8.2 节，T6），以及两类日志查询共用的
// 时间窗口与键集分页规则。租户取自调用方（代租户时为目标租户），在该租户的只读快照中读取；两张日志表没有组织列，
// 不施加数据范围（按租户全量，读取权限由方法的权限码控制）。

// 日志查询的时间窗口规则（AuditService 注释）。
const (
	// LogDefaultWindow 是 occur_time 缺省或只给一端时补齐的窗口长度。
	LogDefaultWindow = 24 * time.Hour
	// LogMaxWindow 是单次查询窗口的最大跨度。
	LogMaxWindow = 31 * 24 * time.Hour
	// logGetSlack 是按 ID 读取单条日志时，以 ID 的时间前缀为中心向两侧放宽的范围（最多覆盖两个相邻分区）。
	logGetSlack = 24 * time.Hour
	// logIDPrecision 是 UUIDv7 时间前缀的精度：ID 时间为发生时间截断到毫秒，窗口上界据此多放宽 1 毫秒。
	logIDPrecision = time.Millisecond
)

// LogTimeRange 是过滤条件中 occur_time 给出的边界（UTC）；零值表示未给出该端。
type LogTimeRange struct {
	// From 为 occur_time >= From。
	From time.Time
	// To 为 occur_time < To。
	To time.Time
}

// ResolveLogWindow 按 AuditService 的规则把过滤边界补齐为有界窗口：都缺省为 [now − 24h, now)；只给下界时上界为 now；
// 只给上界时下界为上界 − 24h。两端随后向上取整到微秒（created_at 为微秒精度，驱动按微秒截断参数；向上取整后
// [下界, 上界) 对微秒值的判定与原边界一致）。取整后下界不早于上界或跨度超过 31 天时返回 INVALID_ARGUMENT（field.filter）。
func ResolveLogWindow(r LogTimeRange, now time.Time) (TimeWindow, error) {
	w := TimeWindow{From: r.From.UTC(), To: r.To.UTC()}
	switch {
	case r.From.IsZero() && r.To.IsZero():
		w.To = now.UTC()
		w.From = w.To.Add(-LogDefaultWindow)
	case r.To.IsZero():
		w.To = now.UTC()
	case r.From.IsZero():
		w.From = w.To.Add(-LogDefaultWindow)
	}
	w.From, w.To = ceilMicro(w.From), ceilMicro(w.To)
	if !w.From.Before(w.To) {
		return TimeWindow{}, InvalidField("filter", "occur_time 的下界须早于上界（只给 >= 时上界为当前时间）")
	}
	if w.To.Sub(w.From) > LogMaxWindow {
		return TimeWindow{}, InvalidField("filter", "occur_time 的范围不能超过 31 天")
	}
	return w, nil
}

// ceilMicro 把时间向上取整到微秒。
func ceilMicro(t time.Time) time.Time {
	c := t.Truncate(time.Microsecond)
	if c.Before(t) {
		c = c.Add(time.Microsecond)
	}
	return c
}

// logGetWindow 返回按 ID 读取单条日志的窗口 [ID 时间 − 1 天, ID 时间 + 1 天 + 1 毫秒)；ID 不是 UUIDv7 时返回 false。
func logGetWindow(id uuid.UUID) (TimeWindow, bool) {
	ts, ok := idgen.Timestamp(id)
	if !ok {
		return TimeWindow{}, false
	}
	ts = ts.UTC()
	return TimeWindow{From: ts.Add(-logGetSlack), To: ts.Add(logGetSlack + logIDPrecision)}, true
}

// LogPosition 是翻页位置：首页解析出的绝对窗口与上一页最后一行（由 service 从 page_token 还原）。
type LogPosition struct {
	// Window 为首页解析出的窗口，翻页沿用，不随当前时间变化。
	Window TimeWindow
	// After 为上一页最后一行的 (created_at, id)。
	After LogCursor
}

// LogListRequest 是日志列表的分页请求。
type LogListRequest struct {
	// Range 为过滤中的 occur_time 边界，只在首页（Position 为 nil）解析为窗口。
	Range LogTimeRange
	// Position 为翻页位置；nil 表示首页。
	Position *LogPosition
	// PageSize 为规范化后的页大小（> 0）。
	PageSize int
}

// LogPage 是一页日志：Window 为本次查询使用的窗口（首页为新解析的窗口，翻页为沿用的窗口），HasMore 表示还有下一页。
type LogPage[T any] struct {
	Items   []T
	Window  TimeWindow
	HasMore bool
}

// logQuerySpec 是一次键集列表查询的参数（由 listLogs 计算后交给具体端口）。
type logQuerySpec struct {
	tenantID uuid.UUID
	window   TimeWindow
	after    *LogCursor
	limit    int
}

// listLogs 是两类日志列表的公共流程：解析调用方与租户，确定窗口与游标，在租户的只读快照中多取 1 行判断下一页。
func listLogs[T any](ctx context.Context, callers *CallerResolver, tx Transactor, clk Clock, req LogListRequest,
	query func(ctx context.Context, q logQuerySpec) ([]T, error),
) (*LogPage[T], error) {
	c, err := callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	q := logQuerySpec{tenantID: c.TenantID(), limit: req.PageSize + 1}
	if req.Position != nil {
		q.window, q.after = req.Position.Window, &req.Position.After
	} else if q.window, err = ResolveLogWindow(req.Range, clk.Now()); err != nil {
		return nil, err
	}
	var rows []T
	err = tx.InSnapshot(ctx, q.tenantID, func(ctx context.Context) error {
		var err error
		rows, err = query(ctx, q)
		return err
	})
	if err != nil {
		return nil, err
	}
	page := &LogPage[T]{Items: rows, Window: q.window, HasMore: len(rows) > req.PageSize}
	if page.HasMore {
		page.Items = rows[:req.PageSize]
	}
	return page, nil
}

// getLog 是两类日志按 ID 读取的公共流程：ID 不是 UUIDv7 时直接返回 notFound，否则在调用方租户的只读快照中按 ID 时间
// ±1 天读取。
func getLog[T any](ctx context.Context, callers *CallerResolver, tx Transactor, id uuid.UUID, notFound error,
	get func(ctx context.Context, tenantID uuid.UUID, w TimeWindow) (T, error),
) (T, error) {
	var out T
	c, err := callers.Resolve(ctx)
	if err != nil {
		return out, err
	}
	w, ok := logGetWindow(id)
	if !ok {
		return out, notFound
	}
	tid := c.TenantID()
	err = tx.InSnapshot(ctx, tid, func(ctx context.Context) error {
		var err error
		out, err = get(ctx, tid, w)
		return err
	})
	return out, err
}

// AuditLogDeps 是审计日志查询用例的依赖。
type AuditLogDeps struct {
	Tx      Transactor
	Callers *CallerResolver
	Audits  AuditLogReader
	Clock   Clock
}

// AuditLogUsecase 实现审计日志查询（AuditService.GetAuditLog / ListAuditLogs）。
type AuditLogUsecase struct{ d AuditLogDeps }

// NewAuditLogUsecase 创建审计日志查询用例。
func NewAuditLogUsecase(d AuditLogDeps) *AuditLogUsecase { return &AuditLogUsecase{d: d} }

// Get 读取调用方租户中 ID 为 id 的审计日志；ID 不是 UUIDv7、不存在或不可见返回 ErrAuditLogNotFound。
func (uc *AuditLogUsecase) Get(ctx context.Context, id uuid.UUID) (*AuditRecord, error) {
	return getLog(ctx, uc.d.Callers, uc.d.Tx, id, ErrAuditLogNotFound,
		func(ctx context.Context, tid uuid.UUID, w TimeWindow) (*AuditRecord, error) {
			return uc.d.Audits.GetAuditLog(ctx, tid, id, w)
		})
}

// List 按发生时间倒序列出调用方租户的审计日志（键集分页，窗口规则见 ResolveLogWindow）。
func (uc *AuditLogUsecase) List(ctx context.Context, f AuditLogFilter, req LogListRequest,
) (*LogPage[*AuditRecord], error) {
	return listLogs(ctx, uc.d.Callers, uc.d.Tx, uc.d.Clock, req,
		func(ctx context.Context, q logQuerySpec) ([]*AuditRecord, error) {
			return uc.d.Audits.ListAuditLogs(ctx, q.tenantID, AuditLogQuery{
				Window: q.window, After: q.after, Limit: q.limit, Filter: f,
			})
		})
}
