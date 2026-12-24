package query

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// Record 保存同一采样时刻的非空属性。MID 只用于扩展表内的键集分批读取。
type Record struct {
	More   bool // 读取达到正文预算，只标记该条之后仍有数据。
	TS     int64
	MID    uuid.UUID
	Values map[string]any
}

// PropertyRead 为单库普通表或扩展表的一次读取。
type PropertyRead struct {
	Origin
	Page
	Columns  schema.Directory
	Extended bool
	MaxBytes int
}

// RawRequest 指定一台设备要查询的属性。
type RawRequest struct {
	Actor      Actor
	DeviceID   uuid.UUID
	Properties []string
	Page
}

// Records 是完整采样时刻组成的一页。可能有更多数据时以最后一项时间翻页。
type Records struct {
	Items []Record
	More  bool
}

// Raw 先校验设备，再分库查询。时间段只决定写入路由，所有库均读取完整时间范围。
func (s *Service) Raw(ctx context.Context, r RawRequest) (Records, error) {
	targets, err := s.Visibility.Resolve(ctx, r.Actor, []uuid.UUID{r.DeviceID}, uuid.Nil)
	if err != nil {
		return Records{}, err
	}
	dbs, err := s.Databases(ctx, r.Actor.TenantID, false)
	if err != nil {
		return Records{}, err
	}
	if err := r.validate(dbs, s.Clock.Now()); err != nil {
		return Records{}, err
	}
	dir, err := s.Catalog.Directory(ctx, r.Actor.TenantID, targets[0].ProductID)
	if err != nil {
		return Records{}, err
	}
	grouped := [2]schema.Directory{{}, {}}
	var missing []string
	for _, id := range r.Properties {
		p, ok := dir[id]
		switch {
		case !ok:
			missing = append(missing, id)
		case p.Ext != 0:
			grouped[1][id] = p
		default:
			grouped[0][id] = p
		}
	}
	if len(missing) > 0 {
		return Records{}, missingProperties(missing)
	}
	sources := make([]PropertyRead, 0, 2*len(dbs))
	for _, db := range dbs {
		for i, columns := range grouped {
			if len(columns) == 0 {
				continue
			}
			sources = append(sources, PropertyRead{
				Origin: Origin{r.Actor.TenantID, targets[0], db},
				Page:   r.Page, Columns: columns, Extended: i == 1, MaxBytes: s.MaxBytes,
			})
		}
	}
	pages := make([]Records, len(sources))
	errs := s.Executor.Run(ctx, r.Actor.TenantID, len(sources), func(ctx context.Context, i int, p Pending) error {
		page, err := s.read(ctx, sources[i], p)
		pages[i] = page
		return err
	})
	if err := FirstError(errs); err != nil {
		return Records{}, err
	}
	return mergePages(pages, r.Page, s.MaxBytes), nil
}

// read 以完整时刻为截断单位。扩展属性按 (ts,mid) 继续读到下一个时刻才能确认前一个时刻完整。
func (s *Service) read(ctx context.Context, r PropertyRead, pending Pending) (Records, error) {
	size := r.Limit
	r.Limit++
	if r.Extended {
		r.Limit = min(256, size*len(r.Columns)+1)
	}
	var page Records
	var used int
	for {
		rows, err := s.Store.Properties(ctx, r, pending)
		if err != nil {
			return Records{}, err
		}
		for _, row := range rows {
			if row.More {
				page.More = true
				return page, nil
			}
			if !page.append(row, r.Ascending, used >= s.MaxBytes, size) {
				return page, nil
			}
			used += row.Bytes()
		}
		if !r.Extended || len(rows) < r.Limit {
			return page, nil
		}
		last := rows[len(rows)-1]
		r.After = Cursor{TS: time.UnixMilli(last.TS), MID: last.MID}
	}
}

func (page *Records) append(row Record, ascending, full bool, size int) bool {
	n := len(page.Items)
	if n == 0 || row.TS != page.Items[n-1].TS {
		if n > 0 && (n >= size || full) {
			page.More = true
			return false
		}
		page.Items = append(page.Items, row)
		return true
	}
	// 同库同属性同一时刻，正序后来的 mid 更大，倒序最先读到的 mid 更大。
	dst := page.Items[n-1].Values
	for id, value := range row.Values {
		if _, ok := dst[id]; !ok || ascending {
			dst[id] = value
		}
	}
	return true
}

// Bytes 估算并约束扫描时暂存的正文大小。最终出站大小由 service 按实际 protobuf 编码计算。
func (row Record) Bytes() int {
	n := 8
	for key, v := range row.Values {
		n += len(key)
		switch val := v.(type) {
		case string:
			n += len(val)
		case JSON:
			n += len(val)
		default:
			n += 8
		}
	}
	return n
}

func mergePages(pages []Records, page Page, maxBytes int) Records {
	var bound int64
	var more bool
	all := make(map[int64]map[string]any)
	for _, p := range pages {
		for _, r := range p.Items {
			if all[r.TS] == nil {
				all[r.TS] = make(map[string]any)
			}
			maps.Copy(all[r.TS], r.Values)
		}
		if !p.More || len(p.Items) == 0 {
			continue
		}
		last := p.Items[len(p.Items)-1].TS
		if !more || before(last, bound, page.Ascending) {
			bound = last
		}
		more = true
	}
	keys := slices.Sorted(maps.Keys(all))
	if !page.Ascending {
		slices.Reverse(keys)
	}
	var out Records
	var used int
	for _, key := range keys {
		r := Record{TS: key, Values: all[key]}
		used += r.Bytes()
		if more && before(bound, key, page.Ascending) || len(out.Items) >= page.Limit ||
			len(out.Items) > 0 && used > maxBytes {
			out.More = true
			return out
		}
		out.Items = append(out.Items, r)
	}
	out.More = more
	return out
}

func before(a, b int64, asc bool) bool {
	if asc {
		return a < b
	}
	return a > b
}
