package dispatch

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/db"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
	"github.com/linxin2429/Starling/services/notify/internal/observe"
)

type level struct {
	Channel                      string
	Ready, Retry, Query          time.Time
	Unknown, Pending, Recovering int
}

func (l *level) add(r level) {
	l.Unknown += r.Unknown
	l.Pending += r.Pending
	l.Recovering += r.Recovering
	merge := func(at *time.Time, v time.Time) {
		if !v.IsZero() && (at.IsZero() || v.Before(*at)) {
			*at = v
		}
	}
	merge(&l.Ready, r.Ready)
	merge(&l.Retry, r.Retry)
	merge(&l.Query, r.Query)
}

func (l *level) publish(m *observe.Metrics, now time.Time) {
	age := func(at time.Time) time.Duration {
		if at.IsZero() {
			return 0
		}
		return max(0, now.Sub(at))
	}
	m.Ready("send", l.Channel, age(l.Ready))
	m.Ready("retry", l.Channel, age(l.Retry))
	m.Ready("query", l.Channel, age(l.Query))
	m.Ready("dispatch", l.Channel, max(age(l.Ready), age(l.Retry)))
	m.Unresolved(l.Channel, "unknown", l.Unknown)
	m.Unresolved(l.Channel, "pending", l.Pending)
	m.Unresolved(l.Channel, "recovering", l.Recovering)
}

// snapshot 只遍历活跃租户的小索引，跨租户只读游标不返回协议、目标和待办内容。
func (s *Store) snapshot(ctx context.Context) error {
	return s.scans.snapshot.RunPages(ctx, s.snapshotPages)
}

func (s *Store) snapshotPages(ctx context.Context, page func(int64, error)) error {
	levels := map[string]*level{}
	for _, ch := range biz.Channels() {
		levels[string(ch)] = &level{Channel: string(ch)}
	}
	cursor := emptyCursor
	now := s.now()
	for {
		var tenants []string
		err := s.platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
			q := s.platform.Conn(ctx).Raw(`SELECT tenant_id FROM notify_dispatch_due
				WHERE due_at IS NOT NULL AND tenant_id>? ORDER BY tenant_id LIMIT 64`, cursor).Scan(&tenants)
			return db.MapError(q.Error)
		}, db.ReadOnly())
		page(int64(len(tenants)), err)
		if err != nil {
			return err
		}
		for _, t := range tenants {
			rows, err := s.levels(ctx, t, now)
			if err != nil {
				return err
			}
			for _, r := range rows {
				if l := levels[r.Channel]; l != nil {
					l.add(r)
				}
			}
			cursor = t
		}
		if len(tenants) < 64 {
			break
		}
	}
	for _, l := range levels {
		l.publish(s.metrics, now)
	}
	return nil
}

func (s *Store) levels(ctx context.Context, t string, at time.Time) ([]level, error) {
	var rows []level
	err := s.tx(ctx, t, func(ctx context.Context) error {
		if err := s.timeoutSLIs(ctx, t, at); err != nil {
			return err
		}
		return db.MapError(s.db.Conn(ctx).Raw(`SELECT d.protocol AS channel,
			min(d.eligible_at) FILTER (WHERE w.operation='SEND' AND d.attempt_count=0 AND d.eligible_at<=?) AS ready,
			min(d.eligible_at) FILTER (WHERE w.operation='SEND' AND d.attempt_count>0 AND d.state='') AS retry,
			min(w.due_at) FILTER (WHERE w.operation='QUERY' AND w.due_at<=? AND NOT w.local_only) AS query,
			COALESCE(sum(d.member_count) FILTER (WHERE d.state='UNKNOWN'),0) AS unknown,
			COALESCE(sum(d.member_count) FILTER (WHERE d.state='ACCEPTED' AND d.receipt_pending),0) AS pending,
			COALESCE(sum(d.member_count) FILTER (WHERE w.state='SENDING' AND w.lease_until<=?),0) AS recovering
			FROM notify_dispatch_work w JOIN notify_dispatch d ON d.tenant_id=w.tenant_id AND d.id=w.dispatch_id
			WHERE w.tenant_id=? AND w.due_at IS NOT NULL GROUP BY d.protocol`, at, at, at, t).Scan(&rows).Error)
	})
	return rows, err
}
