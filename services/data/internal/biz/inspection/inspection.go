// Package inspection 按 UTC 计划日推进数据核对。只记录缺口，不能据巡检结果删除业务行。
package inspection

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/data/internal/biz"
)

const (
	schedule = 2*time.Hour + 10*time.Minute

	// PageSize 是一次核对的元数据引用数上限。
	PageSize = 1000
	// HistorySize 是每租户每个计划日的历史抽查上限。
	HistorySize = 100
)

// Due 返回最近一个已到期的 UTC 02:10，跨若干天的遗漏合并为一次全量核对。
func Due(now time.Time) time.Time {
	return now.UTC().Add(-schedule).Truncate(24 * time.Hour).Add(schedule)
}

// ValidPlan 排除未来、非整点计划及空时刻。旧事件仍可幂等确认。
func ValidPlan(plan, now time.Time) bool {
	return !plan.IsZero() && !plan.After(now) && plan.Equal(Due(plan))
}

// Cursor 只保存表序号和不可变的主键位置，不持有设备、授权或暂存正文。
type Cursor struct {
	Tenant uuid.UUID
	Table  int
	After  uuid.UUID
	Done   bool
}

// Lease 是单页核对的条件提交凭证。After 为最近核对完成的租户。
type Lease struct {
	ID, After          uuid.UUID
	PlanDay, StartedAt time.Time
	Version            int64
	Cursor             Cursor
}

// Published 限定某个已发布的版本，异步读取前后都必须核对代次。
type Published struct {
	ID, TenantID, ProductID, GenerationID uuid.UUID
	Granularity                           string
	WindowStart                           time.Time
	Revision, Rows                        int64
}

// Findings 按核对对象分类，写入同一租约页的结果。
type Findings map[string]int64

// Total 统计本页发现的异常数量。
func (f Findings) Total() int64 {
	var n int64
	for _, count := range f {
		n += count
	}
	return n
}

// Page 为下一次可恢复的主库游标和待核对的已发布窗口。
type Page struct {
	Cursor   Cursor
	After    uuid.UUID
	Findings Findings
	Windows  []Published
}

// Ledger 分离平台租户内的进度和普通租户内的业务核对，禁止跨租户写入。
type Ledger interface {
	ClaimInspection(context.Context) (Lease, error)
	InspectionPage(context.Context, Lease) (Page, error)
	PublicationCurrent(context.Context, Published) (bool, error)
	SaveInspection(context.Context, Lease, Page) error
	FailInspection(context.Context, Lease, error) error
}

// CountRows 只允许按一个租户的既定产品、窗口和已发布代次核对时序行数。
type CountRows func(context.Context, Published) (int64, error)

// Service 在主库事务之外核对时序。查询失败和代次切换均不能推断缺行。
type Service struct {
	Ledger Ledger
	Count  CountRows
}

// Step 仅在进度提交后返回发现数。租约过期时由新持有者从原页重试。
func (s Service) Step(ctx context.Context) (Findings, bool, error) {
	lease, err := s.Ledger.ClaimInspection(ctx)
	if err != nil || lease.ID == uuid.Nil {
		return nil, false, err
	}
	findings, err := s.check(ctx, lease)
	if err != nil {
		// 已经持有真实任务的页租约。工作超时或服务停机时仍给失败审计一个独立的短事务。
		record, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		return nil, false, errors.Join(err, s.Ledger.FailInspection(record, lease, err))
	}
	return findings, true, nil
}

func (s Service) check(ctx context.Context, lease Lease) (Findings, error) {
	page, err := s.Ledger.InspectionPage(ctx, lease)
	if err != nil {
		return nil, err
	}
	if len(page.Windows) > HistorySize {
		return nil, biz.ErrCoverageIncomplete
	}
	if page.Findings == nil {
		page.Findings = make(Findings)
	}
	for _, w := range page.Windows {
		n, err := s.Count(ctx, w)
		if err != nil {
			return nil, err
		}
		current, err := s.Ledger.PublicationCurrent(ctx, w)
		if err != nil {
			return nil, err
		}
		if current && n != w.Rows {
			page.Findings["batch"]++
		}
	}
	if err := s.Ledger.SaveInspection(ctx, lease, page); err != nil {
		return nil, err
	}
	return page.Findings, nil
}
