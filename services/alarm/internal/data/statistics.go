package data

import (
	"context"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

// 分组键只可由服务端常量产生。本地小时同时保留 UTC 起点和真实偏移，覆盖夏令时回拨。
func groupKey(q biz.Query) (string, []any) {
	switch q.GroupBy {
	case "LEVEL":
		return "a.level::text", nil
	case "PRODUCT":
		return "coalesce(a.product_id::text,'PLATFORM')", nil
	case "DEVICE":
		return "coalesce(a.device_id::text,'PLATFORM')", nil
	case "POLICY":
		return "a.policy_id::text", nil
	case "DAY":
		return "to_char(timezone(?,a.raised_at),'YYYY-MM-DD')", []any{q.TimeZone}
	case "HOUR":
		return `to_char(timezone('UTC',date_trunc('hour',a.raised_at,?)),'YYYY-MM-DD"T"HH24:MI:SS"Z"') ||
			'@' || (extract(epoch FROM timezone(?,a.raised_at)-timezone('UTC',a.raised_at))::integer/60)::text`,
			[]any{q.TimeZone, q.TimeZone}
	}
	return "'ALL'::text", nil
}

const statQuery = `WITH candidates AS MATERIALIZED (?),
hits AS (SELECT r.alarm_id,max(r.hit_count) AS count_at FROM alarm_record r JOIN candidates c ON c.id=r.alarm_id
	WHERE r.tenant_id=? AND r.created_at>=? AND r.created_at<=? AND r.change IN ('RAISED','COUNT')
	AND c.last_seen_at>? GROUP BY r.alarm_id),
sample AS (
	SELECT c.k,c.raised_at,CASE WHEN c.last_seen_at<=? THEN c.occurrence_count ELSE h.count_at END AS hits,
	CASE WHEN c.acknowledged_at<=? THEN c.acknowledged_at END AS ack,
	CASE WHEN c.cleared_at<=? THEN c.cleared_at END AS cleared,c.clear_mode
	FROM candidates c LEFT JOIN hits h ON h.alarm_id=c.id),
summary AS (
	SELECT GROUPING(k) AS total,coalesce(k,'ALL') AS key,count(1) AS instances,count(1)-count(cleared) AS active,
	coalesce(sum(hits),0)::bigint AS hits,count(ack) AS acknowledged,count(cleared) AS cleared,
	count(cleared) FILTER (WHERE clear_mode='AUTO') AS automatic,
	count(cleared) FILTER (WHERE clear_mode='MANUAL') AS manual,
	coalesce(sum(floor(extract(epoch FROM (ack-raised_at))*1000)),0)::bigint AS ack_sum,
	coalesce(sum(floor(extract(epoch FROM (cleared-raised_at))*1000)),0)::bigint AS clear_sum,
	count(1)-count(hits) AS missing
	FROM sample GROUP BY GROUPING SETS ((),(k)))
SELECT total,key,instances,active,hits,acknowledged,cleared,automatic,manual,ack_sum,clear_sum,missing
FROM summary ORDER BY total DESC,`

func scanStats(s scanner) (biz.Summary, error) {
	var v biz.Summary
	var total int
	var missing int64
	err := s.Scan(&total, &v.Key, &v.Instances, &v.Active, &v.Hits, &v.Acknowledged, &v.Cleared, &v.Automatic,
		&v.Manual, &v.AckSumMS, &v.ClearSumMS, &missing)
	if err != nil {
		return v, err
	}
	if missing > 0 {
		return v, biz.ErrHistory
	}
	return v, nil
}

// Statistics 同一条语句按首次触发入选，里程碑统一截到观察点，历史命中只重读受影响的月分区。
func (r *Repository) Statistics(ctx context.Context, q biz.Query) (biz.Statistics, error) {
	tx := scope(r.tx(ctx).Table("alarm_instance a").Joins(occurrenceJoin), tenantID(ctx), q.DeviceIDs, q.Platform).
		Where("a.raised_at>=? AND a.raised_at<?", q.Start, q.End)
	fields := instanceFilters()
	delete(fields, "state")
	delete(fields, "update_time")
	tx, err := db.ApplyFilter(tx, q.Conditions, fields)
	if err != nil {
		return biz.Statistics{}, err
	}
	key, args := groupKey(q)
	selected := tx.Select(`a.id,a.raised_at,a.acknowledged_at,a.cleared_at,a.clear_mode,
	o.last_seen_at,o.occurrence_count,`+key+" AS k", args...)
	order := " key ASC"
	limit := 1002
	if q.Top > 0 {
		limit = 1 + int(q.Top)
		order = " instances DESC,key ASC"
		if q.RankHits {
			order = " hits DESC,key ASC"
		}
	}
	at := q.Snapshot
	raw := r.tx(ctx).Raw(statQuery+order+" LIMIT ?", selected, tenantID(ctx), q.Start, at, at, at, at, at, limit)
	rows, err := collect(raw, scanStats)
	if err != nil {
		return biz.Statistics{}, err
	}
	if len(rows) == 0 || len(rows) > 1001 {
		return biz.Statistics{}, biz.ErrRange
	}
	result := biz.Statistics{Query: q, Total: rows[0]}
	if q.GroupBy != "" {
		result.Groups = rows[1:]
	}
	return result, nil
}
