package biz

import (
	"context"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/cronexpr"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/principal"
)

// Reports 以同一口径服务实时查询与导出。调用方提供的设备列表已完成强校验。
type Reports interface {
	IncidentObject(ctx context.Context, id string) (Object, error)
	Incidents(ctx context.Context, q listing.Query, ids []string, platform bool) (Page[Incident], error)
	ChangeBounds(ctx context.Context) (Changes, error)
	ChangeBodies(ctx context.Context, after, through int64) ([][]byte, error)
	Records(ctx context.Context, q Query, cursor RecordCursor, limit int, asc bool) ([]Record, error)
	Statistics(ctx context.Context, q Query) (Statistics, error)
}

// Query 统一描述明细和统计的时间、对象范围、过滤与排行。观察点用于恢复历史时刻。
type Query struct {
	Start, End, Snapshot            time.Time
	Platform                        bool
	DeviceIDs                       []string
	AlarmID, Mid, RootMid, ActionID string
	TimeZone, GroupBy, Filter       string
	Conditions                      []listing.FilterCondition
	Top                             int32
	RankHits                        bool
}

// Summary 以原始毫秒和分母表示均值，缺失样本不会混作零。
type Summary struct {
	Key                                                               string
	Instances, Active, Hits, Acknowledged, Cleared, Automatic, Manual int64
	AckSumMS, ClearSumMS                                              int64
}

// Statistics 有独立于排行和截断的总计行，避免将前 N 的分母作为全部。
type Statistics struct {
	Query  Query
	Total  Summary
	Groups []Summary
}

// RecordCursor 以分区时间、ID 两列严格翻页。
type RecordCursor struct {
	At time.Time
	ID string
}

func (e *Engine) normalize(q *Query, kind string) error {
	now := e.now()
	if q.Snapshot.IsZero() {
		q.Snapshot = now
	}
	if !q.End.After(q.Start) || q.Start.Before(now.Add(-e.Config.Retention)) ||
		q.End.Sub(q.Start) > 31*24*time.Hour || q.Snapshot.After(now) || q.Snapshot.Before(q.End) ||
		q.Snapshot.Sub(q.Start) > e.Config.Retention {
		return ErrRange
	}
	if !validIDs(q.DeviceIDs, 1000) || q.Platform && len(q.DeviceIDs) > 0 {
		return ErrInvalid
	}
	if q.TimeZone == "" {
		q.TimeZone = "UTC"
	}
	zoneVersion := cronexpr.Version
	if q.TimeZone == "UTC" {
		zoneVersion = ""
	}
	if _, err := cronexpr.Location(q.TimeZone, zoneVersion); err != nil {
		return ErrRange
	}
	return q.validateKind(kind)
}

func (q Query) validateKind(kind string) error {
	switch kind {
	case Records:
		if q.GroupBy != "" || q.Top != 0 || q.RankHits {
			return ErrInvalid
		}
	case Stats:
		if q.hasReference() {
			return ErrInvalid
		}
		if q.Top > 0 && !slices.Contains([]string{"PRODUCT", "DEVICE", "POLICY"}, q.GroupBy) {
			return ErrInvalid
		}
		if q.Top < 0 || q.Top > 100 || q.RankHits && q.Top == 0 {
			return ErrInvalid
		}
		if !slices.Contains([]string{"", "LEVEL", "PRODUCT", "POLICY", "DEVICE", "HOUR", "DAY"}, q.GroupBy) {
			return ErrInvalid
		}
	default:
		return ErrInvalid
	}
	return nil
}

func (q Query) hasReference() bool {
	return q.AlarmID != "" || q.Mid != "" || q.RootMid != "" || q.ActionID != ""
}

// History 要求有直接引用并限制分区范围。不输出加密备注和收件人。
func (e *Engine) History(ctx context.Context, c Command, q Query, cursor RecordCursor, limit int) ([]Record, error) {
	if !q.hasReference() || limit < 1 || limit > 501 {
		return nil, ErrInvalid
	}
	if q.End.Sub(q.Start) > 31*24*time.Hour {
		return nil, ErrRange
	}
	if now := e.now(); q.End.After(now) {
		q.End = now
	}
	if err := e.normalize(&q, Records); err != nil {
		return nil, err
	}
	visible, access, err := e.scoped(ctx, c.TenantID, q.DeviceIDs, q.Platform, readAlarm)
	if err != nil {
		return nil, err
	}
	q.DeviceIDs = visible
	rows, err := e.read(ctx, c.TenantID, func(ctx context.Context) ([]Record, error) {
		return e.Store.Records(ctx, q, cursor, limit, false)
	})
	if err != nil {
		return nil, err
	}
	if !access.valid(e.now()) {
		return nil, ErrDenied
	}
	if access.DataScope != principal.ScopeAll {
		for i := range rows {
			rows[i].redactMatches()
		}
	}
	return rows, nil
}

// Statistics 按首次触发时间入选，按观察时刻计算后续里程碑。
func (e *Engine) Statistics(ctx context.Context, c Command, q Query) (Statistics, error) {
	if err := e.normalize(&q, Stats); err != nil {
		return Statistics{}, err
	}
	ids, access, err := e.scoped(ctx, c.TenantID, q.DeviceIDs, q.Platform, readAlarm, "alarm:alarm:statistics")
	if err != nil {
		return Statistics{}, err
	}
	q.DeviceIDs = ids
	return e.checkedRead(ctx, c.TenantID, access, func(ctx context.Context) (Statistics, error) {
		return e.Store.Statistics(ctx, q)
	})
}

func (r *Record) redactMatches() {
	r.RecheckAt = time.Time{}
	seen := make(map[string]bool)
	var matches []Match
	for _, v := range r.Matches {
		if !seen[v.Reason] {
			matches = append(matches, Match{Reason: v.Reason})
			seen[v.Reason] = true
		}
	}
	r.Matches = matches
}
