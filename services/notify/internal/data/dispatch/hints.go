package dispatch

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/db"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// pickup 使没有出口直连的 API 副本所领取的提示也能被其他副本发现。
// 只复制仍处于 LEASED 的最小元数据，不恢复证明、不换代、不授予外发权。
func (s *Store) pickup(ctx context.Context, cursor string) (string, error) {
	var tenants []string
	now := s.now()
	err := s.scans.pickup.Run(ctx, func(ctx context.Context) (int64, error) {
		err := s.platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
			q := s.platform.Conn(ctx).Raw(`SELECT tenant_id FROM notify_dispatch_due
			WHERE due_at<=? AND tenant_id>?::uuid ORDER BY tenant_id LIMIT 4`,
				now.Add(biz.WorkLease), cursor).Scan(&tenants)
			return db.MapError(q.Error)
		}, db.ReadOnly())
		return int64(len(tenants)), err
	})
	if err != nil {
		return cursor, err
	}
	for _, t := range tenants {
		err := s.readLeases(ctx, t, now)
		if err != nil {
			return cursor, err
		}
		cursor = t
	}
	if len(tenants) < 4 {
		cursor = emptyCursor
	}
	return cursor, nil
}

const emptyCursor = "00000000-0000-0000-0000-000000000000"

func (s *Store) readLeases(ctx context.Context, t string, now time.Time) error {
	var offers []biz.Offer
	err := s.tx(ctx, t, func(ctx context.Context) error {
		q := s.db.Conn(ctx).Raw(`SELECT w.tenant_id,w.id AS job_id,w.generation,w.lease_until AS expire_time,
			w.operation,d.protocol AS channel,d.target_hmac AS target_key
			FROM notify_dispatch_work w JOIN notify_dispatch d ON d.tenant_id=w.tenant_id AND d.id=w.dispatch_id
			WHERE w.tenant_id=? AND w.state='LEASED' AND w.due_at>? AND NOT w.local_only
			ORDER BY w.due_at,w.id LIMIT 16`, t, now).Scan(&offers)
		return db.MapError(q.Error)
	})
	if err != nil {
		return err
	}
	s.hints.add(now, offers)
	return nil
}
