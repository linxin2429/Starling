package sink

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
)

type backlog struct {
	publish, takeover, reportAge time.Duration
	target, tenant, group        usage
	closed, open, half           int
}

type usage struct{ count, size float64 }

func (u *usage) add(count, size int64, l limit) {
	if l.count > 0 && l.size > 0 {
		u.count = max(u.count, float64(count)/float64(l.count))
		u.size = max(u.size, float64(size)/float64(l.size))
	}
}

func (b *backlog) report(m Gauges) {
	m.SinkOldest("publish", b.publish)
	m.SinkOldest("takeover", b.takeover)
	m.SinkOldest("report", b.reportAge)
	for name, v := range map[string]usage{"target": b.target, "tenant": b.tenant, "group": b.group} {
		m.SinkBudget(name, "messages", v.count)
		m.SinkBudget(name, "bytes", v.size)
	}
	m.SinkCircuits("closed", b.closed)
	m.SinkCircuits("open", b.open)
	m.SinkCircuits("half_open", b.half)
}

func elapsed(now, at time.Time) time.Duration {
	if at.IsZero() {
		return 0
	}
	return max(0, now.Sub(at))
}

func (s *Store) measure(ctx context.Context, tenant string, b *backlog) error {
	return s.tx(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		var rows []budgetRow
		err := tx.Raw(`SELECT scope_kind,pending_count,pending_bytes,publish_count,publish_bytes
            FROM rule_sink_budget WHERE tenant_id=? AND group_name=?`,
			tenant, s.Registry[tenant].Group).Scan(&rows).Error
		if err != nil {
			return db.MapError(err)
		}
		share := s.groupShare(tenant)
		for i := range rows {
			r := &rows[i]
			if r.ScopeKind == "TENANT" {
				b.tenant.add(r.PendingCount, r.PendingBytes, r.pendingLimit())
				b.group.add(r.PublishCount, r.PublishBytes, share)
			} else {
				b.target.add(r.PendingCount, r.PendingBytes, r.pendingLimit())
			}
		}
		var v struct {
			Closed, Open, Half        int
			Publish, Takeover, Report time.Time
		}
		err = found(tx.Raw(`SELECT
            count(*) FILTER (WHERE circuit='CLOSED') AS closed,
            count(*) FILTER (WHERE circuit IN ('OPEN','BLOCKED')) AS open,
            count(*) FILTER (WHERE circuit='HALF_OPEN') AS half,
            (SELECT min(created_at) FROM rule_sink_dispatch WHERE tenant_id=? AND state='PENDING') AS publish,
            (SELECT min(published_at) FROM rule_sink_dispatch WHERE tenant_id=? AND state='PUBLISHED') AS takeover,
            (SELECT min(d.updated_at) FROM rule_delivery d JOIN rule_sink_dispatch f
                ON f.tenant_id=d.tenant_id AND f.action_id=d.action_id
                WHERE d.tenant_id=? AND f.applied_revision<d.result_revision AND f.released_at IS NULL) AS report
            FROM rule_sink_runtime WHERE tenant_id=?`, tenant, tenant, tenant, tenant).Scan(&v))
		if err != nil {
			return err
		}
		now := s.now()
		b.publish = max(b.publish, elapsed(now, v.Publish))
		b.takeover = max(b.takeover, elapsed(now, v.Takeover))
		b.reportAge = max(b.reportAge, elapsed(now, v.Report))
		b.closed += v.Closed
		b.open += v.Open
		b.half += v.Half
		return nil
	})
}
