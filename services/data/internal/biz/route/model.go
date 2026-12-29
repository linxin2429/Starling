// Package route 管理租户的时序库档位与按接收时间路由的不可变快照。
package route

import (
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"
)

// Database 对应 TD-06 的设备库。KeepDays 决定最早可读、可写时间。
type Database struct {
	Name     string
	KeepDays int
}

// Since 返回相对于 now 的保留期起点。
func (d Database) Since(now time.Time) time.Time {
	return now.Add(-time.Duration(d.KeepDays) * 24 * time.Hour)
}

// RawSince 给设备补传留出一天处理时间，写入和完整性证明按同一接收边界判断。
func (d Database) RawSince(received time.Time) time.Time {
	return d.Since(received).Add(48 * time.Hour).UTC().Truncate(time.Millisecond)
}

// Catalog 是以档位为键的设备库清单，由装配层从 TD-06 的唯一定义生成。
type Catalog map[string]Database

func (catalog Catalog) byName(name string) Database {
	for _, db := range catalog {
		if db.Name == name {
			return db
		}
	}
	return Database{}
}

// State 是从 iam 同一版本序列取得的租户状态。
type State struct {
	TenantID uuid.UUID
	Tier     string
	Version  int64
}

// Period 是一个左闭右开的路由区间。首段、末段分别向两侧无限延伸。
type Period struct {
	Database  string     `json:"database"`
	StartTime *time.Time `json:"start_time"`
	EndTime   *time.Time `json:"end_time"`
}

// Storage 保存单个租户的档位变更历史。Periods 在发布给缓存后不可修改。
type Storage struct {
	State
	Periods                               []Period
	RawPrunedThrough, MirrorPrunedThrough time.Time
	Revision                              int64
}

// Validate 在进入缓存前拒绝未知库、间隙、倒序以及档位与末段不一致的记录。
func (r Storage) Validate(catalog Catalog) error {
	n := len(r.Periods)
	if r.TenantID == uuid.Nil || r.Version <= 0 || n == 0 ||
		r.Periods[0].StartTime != nil || r.Periods[n-1].EndTime != nil ||
		catalog[r.Tier].Name != r.Periods[n-1].Database {
		return errors.New("档位记录缺少租户、版本或有效的起止段")
	}
	for i, p := range r.Periods {
		if catalog.byName(p.Database).KeepDays <= 0 {
			return errors.New("档位记录中存在未知库")
		}
		if i > 0 && !adjacent(r.Periods[i-1], p) {
			return errors.New("档位时间段间隔不连续或倒序")
		}
	}
	return nil
}

func adjacent(prev, next Period) bool {
	return prev.EndTime != nil && next.StartTime != nil && prev.EndTime.Equal(*next.StartTime) &&
		next.StartTime.Nanosecond()%int(time.Millisecond) == 0 &&
		(next.EndTime == nil || !next.EndTime.Before(*next.StartTime))
}

func (r Storage) active(catalog Catalog, now time.Time) []Database {
	seen := make(map[string]bool, len(catalog))
	all := make([]Database, 0, len(catalog))
	for _, p := range slices.Backward(r.Periods) {
		db := catalog.byName(p.Database)
		if seen[p.Database] || (p.EndTime != nil && !p.EndTime.Add(5*time.Minute).After(db.Since(now))) {
			continue
		}
		all = append(all, db)
		seen[p.Database] = true
	}
	slices.Reverse(all)
	return all
}

// Next 保留所有未生效的时间段，允许同一毫秒多次换档。只裁去连续的过期前缀，
// 避免中间短保留期档位过期后，重投消息被误写到前后长保留期的库。
func (r Storage) Next(state State, catalog Catalog, now time.Time, delay time.Duration) (Storage, bool) {
	db := catalog[state.Tier]
	if len(r.Periods) == 0 {
		return Storage{State: state, Periods: []Period{{Database: db.Name}}, Revision: 1}, true
	}
	periods := r.Periods
	for len(periods) > 1 {
		p := periods[0]
		if !p.empty() && p.EndTime.Add(5*time.Minute).After(catalog.byName(p.Database).Since(now)) {
			break
		}
		if !p.empty() {
			r.RawPrunedThrough = later(r.RawPrunedThrough, p.EndTime.Add(5*time.Minute))
			r.MirrorPrunedThrough = later(r.MirrorPrunedThrough, *p.EndTime)
		}
		periods = periods[1:]
	}
	changed := state.Version > r.Version
	if !changed && len(periods) == len(r.Periods) {
		return r, false
	}
	periods = slices.Clone(periods)
	periods[0].StartTime = nil
	if !changed {
		state = r.State
	}
	if r.Tier != state.Tier {
		last := &periods[len(periods)-1]
		activation := now.Add(delay).UTC().Truncate(time.Millisecond)
		if last.StartTime != nil && activation.Before(*last.StartTime) {
			activation = *last.StartTime
		}
		last.EndTime = &activation
		periods = append(periods, Period{Database: db.Name, StartTime: &activation})
	}
	r.State, r.Periods = state, periods
	r.Revision++
	return r, true
}

func later(a, b time.Time) time.Time {
	if a.Before(b) {
		return b
	}
	return a
}

func (p Period) empty() bool {
	return p.StartTime != nil && p.EndTime != nil && p.EndTime.Equal(*p.StartTime)
}

// Series 区分接收余量和允许超前量不同的来源。
type Series uint8

// 原始属性和事件、数值镜像、连接状态各有独立的完整性下界。
const (
	Raw Series = iota
	Mirror
	Status
)

// Bounds 在主库读取的路由版本上按现时 KEEP 与已裁前缀计算安全起点。
// 原始表允许超前五分钟；镜像不含超前点。历史补报的采样时间没有路由段起点下限。
func (r Storage) Bounds(catalog Catalog, now time.Time, series Series) (time.Time, []Database) {
	now = now.UTC().Truncate(time.Millisecond)
	through, skew := r.RawPrunedThrough, 5*time.Minute
	if series == Mirror {
		through, skew = r.MirrorPrunedThrough, 0
	}
	for _, p := range r.Periods {
		if p.empty() || p.StartTime != nil && p.StartTime.After(now) {
			continue
		}
		db := catalog.byName(p.Database)
		cut := db.Since(now).Add(24 * time.Hour)
		if series == Raw {
			cut = db.RawSince(now)
		}
		if p.EndTime != nil && p.EndTime.Add(skew).Before(cut) {
			cut = p.EndTime.Add(skew)
		}
		through = later(through, cut)
	}
	return through, r.active(catalog, now)
}
