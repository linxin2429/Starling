// Package archive 只读规则执行摘要，列表和后台核销使用相互独立的投影。
package archive

import (
	"bytes"
	"context"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

// Record 表示一条可展示的归档，不包含用于核销的传输字节摘要。
type Record struct {
	query.Cursor
	ExecutionID, BindingID, VersionID                   uuid.UUID
	InputMID, RootMID, CausationMID, DeviceID, ActionID uuid.UUID
	Revision, DurationMS, ActionCount, FailedCount      int64
	Hop                                                 int32
	State, Source, Node, Reason                         string
	Restricted                                          bool
}

// Filter 只能缩小指定规则的查询范围。
type Filter struct {
	RuleID, InputMID, RootMID, ExecutionID, VersionID uuid.UUID
}

// Read 用复合键按时间倒序读取一批候选。
type Read struct {
	TenantID uuid.UUID
	Filter
	query.Page
}

// Store 不允许批量核销接口访问其他投影。
type Store interface {
	Records(ctx context.Context, r Read, p query.Pending) ([]Record, error)
	Digests(ctx context.Context, r DigestRead, p query.Pending) ([]Digest, error)
}

// Service 在授权范围内按设备复核，最多扫描十批候选。
type Service struct {
	Proof   func(context.Context) (Proof, error)
	Query   *query.Service
	Store   Store
	Observe func(context.Context, string)
	Scanned func(context.Context, string, int64)
}

// Page 即便没有可见记录也可能带有下一页的内部游标。
type Page struct {
	Items []Record
	Next  query.Cursor
}

func invalid(msg string) error { return errorx.InvalidArgument(errorx.ReasonInvalidArgument, msg) }

func validActor(a query.Actor) bool {
	s := a.Scope
	return a.TenantID != uuid.Nil && s.RequireCurrent &&
		s.DataScope >= principal.ScopeAll && s.DataScope <= principal.ScopeCustom
}

// List 只推进到已实际检查的最后一个主键。隐藏记录既不计总数也不使后续可见记录漏读。
func (s Service) List(ctx context.Context, a query.Actor, f Filter, page query.Page) (Page, error) {
	if !validActor(a) || f.RuleID == uuid.Nil {
		return Page{}, biz.ErrPermissionDenied
	}
	now := s.Query.Clock.Now().UTC()
	if err := analytics.ValidateRange(page.Range, now, 31*24*time.Hour); err != nil {
		return Page{}, err
	}
	if page.Start.Before(now.Add(-400 * 24 * time.Hour)) {
		return Page{}, biz.ErrQueryRangeExceeded
	}
	if page.Limit <= 0 || page.Limit > 100 || page.Ascending {
		return Page{}, invalid("归档页长度或排序无效")
	}
	out := Page{Items: make([]Record, 0, page.Limit)}
	r := Read{TenantID: a.TenantID, Filter: f, Page: page}
	r.Limit = 100
	for range 10 {
		rows, err := s.read(ctx, r)
		if err != nil {
			return Page{}, err
		}
		visible, err := s.visible(ctx, a, rows)
		if err != nil {
			return Page{}, err
		}
		if out.take(a, &r, rows, visible, page.Limit) {
			return out, nil
		}
		if len(rows) < r.Limit {
			return out, nil
		}
	}
	out.Next = r.After
	return out, nil
}

func authorized(a query.Actor, row *Record, visible map[uuid.UUID]bool) bool {
	if row.Restricted && a.Scope.DataScope != principal.ScopeAll {
		return false
	}
	if row.DeviceID == uuid.Nil {
		return a.Scope.DataScope == principal.ScopeAll
	}
	return visible[row.DeviceID]
}

func (s Service) read(ctx context.Context, r Read) ([]Record, error) {
	var rows []Record
	err := query.FirstError(s.Query.Executor.Run(ctx, r.TenantID, 1,
		func(ctx context.Context, _ int, track query.Pending) error {
			var err error
			rows, err = s.Store.Records(ctx, r, track)
			return err
		}))
	if err != nil {
		return nil, err
	}
	if len(rows) > r.Limit {
		return nil, biz.ErrUnavailable
	}
	if s.Scanned != nil {
		s.Scanned(ctx, "rule_execution", int64(len(rows)))
	}
	for i := range rows {
		row := &rows[i]
		if row.MID == uuid.Nil || row.TS.Before(r.Start) || !row.TS.Before(r.End) || !before(row.Cursor, r.After) {
			return nil, biz.ErrUnavailable
		}
		r.After = row.Cursor
	}
	return rows, nil
}

func before(x, prev query.Cursor) bool {
	return prev.TS.IsZero() || x.TS.Before(prev.TS) || x.TS.Equal(prev.TS) && bytes.Compare(x.MID[:], prev.MID[:]) < 0
}

func (s Service) visible(ctx context.Context, a query.Actor, rows []Record) (map[uuid.UUID]bool, error) {
	ids := make([]uuid.UUID, 0, len(rows))
	for i := range rows {
		x := &rows[i]
		if x.DeviceID == uuid.Nil || x.Restricted && a.Scope.DataScope != principal.ScopeAll ||
			slices.Contains(ids, x.DeviceID) {
			continue
		}
		ids = append(ids, x.DeviceID)
	}
	if len(ids) == 0 {
		return nil, nil
	}
	page, err := s.Query.Visibility.Select(ctx, a, query.Selection{IDs: ids})
	if err != nil {
		return nil, err
	}
	visible := make(map[uuid.UUID]bool, len(page.Items))
	for _, d := range page.Items {
		visible[d.DeviceID] = true
	}
	return visible, nil
}

func (out *Page) take(a query.Actor, r *Read, rows []Record, visible map[uuid.UUID]bool, limit int) bool {
	for i := range rows {
		row := &rows[i]
		r.After = row.Cursor
		if !authorized(a, row, visible) {
			continue
		}
		out.Items = append(out.Items, *row)
		if len(out.Items) == limit {
			if i+1 < len(rows) || len(rows) == r.Limit {
				out.Next = row.Cursor
			}
			return true
		}
	}
	return false
}
