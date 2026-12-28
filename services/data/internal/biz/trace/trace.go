// Package trace 在短时间窗口内按 mid 定位设备，通过可见性检查后关联同设备流水。
package trace

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
)

// Result 表示一次按 mid 查询关联到的完整设备流水，指令应答至多返回最早的 10 条。
type Result struct {
	DeviceID                    uuid.UUID
	Messages, Events            []query.Entry
	Connection, Status, Command *query.Entry
}

type search struct {
	*query.Service
	tenant uuid.UUID
	dbs    []route.Database
	now    time.Time
}

func notFound(mid uuid.UUID) error {
	return biz.ErrMessageTraceNotFound.WithMetadata("message_trace", "messageTraces/"+mid.String())
}

// Get 只在指定租户定位 mid。消息不存在、已过期或设备不可见时返回相同的错误和元数据。
// 成功的报文默认没有处理记录，此时事件与指令只返回自身的流水，属性行不带 mid，属性报文按不存在处理。
func Get(ctx context.Context, data *query.Service, actor query.Actor, mid uuid.UUID) (Result, error) {
	t, ok := idgen.Timestamp(mid)
	if !ok {
		return Result{}, notFound(mid)
	}
	dbs, err := data.Databases(ctx, actor.TenantID, false)
	if err != nil {
		return Result{}, err
	}
	s := search{Service: data, tenant: actor.TenantID, dbs: dbs, now: data.Clock.Now()}
	key, err := s.locate(ctx, t, mid)
	if err != nil {
		return Result{}, err
	}
	if key == nil {
		return Result{}, notFound(mid)
	}
	if _, err := s.Visibility.Resolve(ctx, actor, []uuid.UUID{key.DeviceID}, uuid.Nil); err != nil {
		if errors.Is(err, biz.ErrDeviceNotFound) {
			return Result{}, notFound(mid)
		}
		return Result{}, err
	}
	f := query.Filter{Kind: key.Kind, MIDs: []uuid.UUID{key.MID}}
	rows, err := s.lookup(ctx, key.DeviceID, f, point(key.TS), 1, false)
	if err != nil {
		return Result{}, err
	}
	if len(rows) == 0 {
		return Result{}, notFound(mid)
	}
	return s.associate(ctx, &rows[0])
}

func point(t time.Time) query.Range { return query.Range{Start: t, End: t.Add(time.Millisecond)} }

func around(t time.Time, earlier, later time.Duration) query.Range {
	return query.Range{Start: t.Add(-earlier), End: t.Add(later + time.Millisecond)}
}

func (s search) reads(device uuid.UUID, f query.Filter, p query.Page) []query.LogRead {
	dbs := s.dbs
	if f.Kind.TraceTable() {
		dbs = []route.Database{s.TraceDB}
	}
	out := make([]query.LogRead, len(dbs))
	for i, db := range dbs {
		out[i] = query.LogRead{TenantID: s.tenant, DeviceID: device, Database: db, Page: p, Filter: f}
	}
	return out
}

func (s search) lookup(ctx context.Context, device uuid.UUID, f query.Filter, r query.Range, limit int, asc bool) (
	[]query.Entry, error,
) {
	if !r.Start.Before(r.End) {
		return nil, nil
	}
	p := query.Page{Range: r, Limit: limit, Ascending: asc}
	rows, err := s.ReadLogs(ctx, s.tenant, s.reads(device, f, p))
	if err != nil {
		return nil, err
	}
	merged := query.MergeLogs(rows, asc)
	return merged[:min(len(merged), limit)], nil
}

func (s search) locate(ctx context.Context, t time.Time, mid uuid.UUID) (*query.Entry, error) {
	short, wide := around(t, time.Second, time.Second), around(t, 120*time.Second, time.Minute)
	for _, r := range []query.Range{short, wide} {
		reads := make([]query.LogRead, 0, 2+3*len(s.dbs))
		kinds := []query.Kind{query.MessageLog, query.ConnectionLog, query.StatusLog, query.CommandLog, query.EventLog}
		for _, kind := range kinds {
			f := query.Filter{Kind: kind, MIDs: []uuid.UUID{mid}, KeysOnly: true}
			reads = append(reads, s.reads(uuid.Nil, f, query.Page{Range: r, Limit: 1})...)
		}
		groups, err := s.ReadLogs(ctx, s.tenant, reads)
		if err != nil {
			return nil, err
		}
		for _, group := range groups {
			if len(group) > 0 {
				return &group[0], nil
			}
		}
	}
	return s.origin(ctx, uuid.Nil, wide, mid)
}

// origin 只扫描具有相同 UUIDv7 毫秒前缀的报文，逐个验算事件序号。定位前不读取原文。
func (s search) origin(ctx context.Context, device uuid.UUID, r query.Range, mid uuid.UUID) (*query.Entry, error) {
	const batch = 256
	page := query.Page{Range: r, Limit: batch}
	filter := query.Filter{Kind: query.MessageLog, Prefix: mid, KeysOnly: device == uuid.Nil}
	for {
		parts, err := s.ReadLogs(ctx, s.tenant, s.reads(device, filter, page))
		if err != nil {
			return nil, err
		}
		rows := parts[0]
		for i := range rows {
			if derived(ctx, &rows[i], mid) {
				return &rows[i], nil
			}
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if len(rows) < batch {
			return nil, nil
		}
		page.After = rows[len(rows)-1].Cursor
	}
}

func derived(ctx context.Context, row *query.Entry, mid uuid.UUID) bool {
	if row.Message == nil || !query.SamePrefix(row.MID, mid) {
		return false
	}
	for i := range row.Message.EventCount {
		if ctx.Err() != nil {
			return false
		}
		if idgen.Derive(row.MID, uint32(i)) == mid {
			return true
		}
	}
	return false
}
