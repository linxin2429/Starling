package query

import (
	"bytes"
	"context"
	"maps"
	"slices"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
)

// LogRequest 为设备流水列表请求。
type LogRequest struct {
	Actor    Actor
	DeviceID uuid.UUID
	Page
	Filter
}

// TraceTable 判断是否使用固定短保留期的追踪库。
func (k Kind) TraceTable() bool { return k == MessageLog || k == ConnectionLog }

// DeviceArchive 标记只能按单台设备查询、不参加报文追踪的流水。
func (k Kind) DeviceArchive() bool { return k == DeviceLog || k == JobLog || k == OTALog }

// Logs 对明确设备的查询逐次验证授权，分页时额外取一行判断是否还有数据。
func (s *Service) Logs(ctx context.Context, r LogRequest) ([]Entry, bool, error) {
	if _, err := s.Visibility.Resolve(ctx, r.Actor, []uuid.UUID{r.DeviceID}, uuid.Nil); err != nil {
		return nil, false, err
	}
	dbs, err := s.Databases(ctx, r.Actor.TenantID, r.Kind.TraceTable())
	if err != nil {
		return nil, false, err
	}
	if err := r.validate(dbs, s.Clock.Now()); err != nil {
		return nil, false, err
	}
	reads := make([]LogRead, len(dbs))
	for i, db := range dbs {
		reads[i] = LogRead{
			TenantID: r.Actor.TenantID, DeviceID: r.DeviceID, Database: db,
			Page: r.Page, Filter: r.Filter,
		}
		reads[i].Limit++
	}
	rows, err := s.ReadLogs(ctx, r.Actor.TenantID, reads)
	if err != nil {
		return nil, false, err
	}
	all := MergeLogs(rows, r.Ascending)
	return all[:min(len(all), r.Limit)], len(all) > r.Limit, nil
}

// ReadLogs 执行流水列表与全链路关联查询。可见性解析前仅允许按租户与 mid 缩窄范围的定位。
func (s *Service) ReadLogs(ctx context.Context, tenant uuid.UUID, reads []LogRead) ([][]Entry, error) {
	result := make([][]Entry, len(reads))
	errs := s.Executor.Run(ctx, tenant, len(reads), func(ctx context.Context, i int, p Pending) error {
		r := reads[i]
		if r.TenantID != tenant || !r.Scoped() {
			return biz.ErrPermissionDenied
		}
		rows, err := s.Store.Logs(ctx, r, p)
		result[i] = rows
		return err
	})
	if err := FirstError(errs); err != nil {
		return nil, err
	}
	return result, nil
}

// VisibleEvents 一次核对派生事件所属的设备，只取本次请求中的可见交集。
func (v *Visibility) VisibleEvents(ctx context.Context, actor Actor, keys []Entry) (Filter, error) {
	f := Filter{Kind: EventLog}
	seen := make(map[uuid.UUID]bool)
	var ids []uuid.UUID
	for i := range keys {
		id := keys[i].DeviceID
		if !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return f, nil
	}
	page, err := v.request(ctx, actor, Selection{IDs: ids})
	if err != nil {
		return Filter{}, err
	}
	products := page.products()
	for _, id := range ids {
		if products[id] != uuid.Nil {
			f.visible = append(f.visible, id)
		}
	}
	for i := range keys {
		if products[keys[i].DeviceID] != uuid.Nil {
			f.MIDs = append(f.MIDs, keys[i].MID)
		}
	}
	return f, nil
}

// MergeLogs 将旧库到新库的结果按复合主键归并。指令只取最高 revision。
func MergeLogs(parts [][]Entry, ascending bool) []Entry {
	index := make(map[Cursor]Entry)
	for _, part := range parts {
		for i := range part {
			row := &part[i]
			prev := index[row.Cursor]
			if prev.Command != nil && row.Command != nil && prev.Command.Revision > row.Command.Revision {
				continue
			}
			index[row.Cursor] = *row
		}
	}
	out := slices.Collect(maps.Values(index))
	slices.SortFunc(out, func(a, b Entry) int {
		order := a.TS.Compare(b.TS)
		if order == 0 {
			order = bytes.Compare(a.MID[:], b.MID[:])
		}
		if !ascending {
			return -order
		}
		return order
	})
	return out
}

// SamePrefix 检查两个 mid 是否具有相同的 UUIDv7 时间前缀。
func SamePrefix(a, b uuid.UUID) bool {
	at, ok := idgen.Timestamp(a)
	bt, valid := idgen.Timestamp(b)
	return ok && valid && at.Equal(bt)
}
