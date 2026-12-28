package data

import (
	"context"
	"strings"
	"time"

	"go.opentelemetry.io/otel/propagation"
	"gorm.io/gorm"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

// Capacity 在创建目标前按租户串行预留，单独拒绝满额的渠道，不影响其他分支。
func (s *Store) Capacity(ctx context.Context, t uuid.UUID, targets []*biz.Target) error {
	tx, err := s.tx(ctx, t)
	if err != nil {
		return err
	}
	if err := tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended(?,1))", t.String()).Error; err != nil {
		return err
	}
	var counts []struct {
		ChannelID uuid.UUID
		Pending   int
	}
	err = tx.Raw(`SELECT channel_id, count(*) AS pending FROM notification_delivery
 WHERE tenant_id=? AND created_at>=? AND state IN ('processing','queued') GROUP BY channel_id`,
		t, s.now().Add(-retention)).Scan(&counts).Error
	if err != nil {
		return err
	}
	total := 0
	pending := make(map[uuid.UUID]int, len(counts))
	for _, count := range counts {
		total += count.Pending
		pending[count.ChannelID] = count.Pending
	}
	for _, item := range targets {
		if item.State != biz.Processing {
			continue
		}
		if total >= 10000 || pending[item.Channel.ID] >= 2000 {
			item.State, item.Reason = biz.Failed, "QUEUE_FULL"
			continue
		}
		total++
		pending[item.Channel.ID]++
	}
	return nil
}

type reservation struct {
	ID          uuid.UUID
	Digest      []byte
	MemberCount int
	Sealed      bool
}

// Reserve 批量登记 UTC 窗口，返回与输入同序的桶。用目的指纹关联写回，不依赖数据库返回顺序。
func (s *Store) Reserve(ctx context.Context, t uuid.UUID, keys []biz.BatchKey, limit int) ([]uuid.UUID, error) {
	if len(keys) == 0 || len(keys) > 500 {
		return nil, biz.ErrSelector
	}
	tx, err := s.tx(ctx, t)
	if err != nil {
		return nil, err
	}
	now := s.now()
	positions := make(map[string]int, len(keys))
	args := make([]any, 0, len(keys)*9+1)
	for i, key := range keys {
		month := monthOf(key.Start)
		digest := s.blind(t, "group", month, key.Digest)
		if _, ok := positions[string(digest)]; ok || len(digest) == 0 {
			return nil, biz.ErrIntegrity
		}
		positions[string(digest)] = i
		args = append(args, s.ids.New(), t, month, digest, key.Start, now, now, system, system)
	}
	args = append(args, limit)
	values := strings.TrimSuffix(strings.Repeat("(?,?,?,?,?,1,false,?,?,?,?),", len(keys)), ",")
	var rows []reservation
	err = tx.Raw(`INSERT INTO notify_batch
 (id,tenant_id,fingerprint_version,group_hmac,bucket_start,member_count,sealed,created_at,updated_at,
 created_by,updated_by) VALUES `+values+` ON CONFLICT(tenant_id,group_hmac,bucket_start) WHERE NOT sealed
 DO UPDATE SET member_count=notify_batch.member_count+1,
 sealed=notify_batch.member_count+1>=?,updated_at=EXCLUDED.updated_at
 RETURNING id,group_hmac AS digest,member_count,sealed`, args...).Scan(&rows).Error
	if err != nil {
		return nil, err
	}
	if len(rows) != len(keys) {
		return nil, biz.ErrIntegrity
	}
	out := make([]uuid.UUID, len(keys))
	due := make([]deliveryTime, 0, len(keys))
	for _, r := range rows {
		i, ok := positions[string(r.Digest)]
		if !ok || out[i] != uuid.Nil {
			return nil, biz.ErrIntegrity
		}
		out[i] = r.ID
		if r.Sealed {
			due = append(due, deliveryTime{r.ID, now})
		} else if r.MemberCount == 1 {
			due = append(due, deliveryTime{r.ID, keys[i].Due})
		}
	}
	return out, s.scheduleDeliveries(tx, t, due)
}

type deliveryTime struct {
	group uuid.UUID
	due   time.Time
}

// 同一请求的新桶一次写入待办，只更新一次租户最早到期时刻。免打扰由投递前重新计算。
func (s *Store) scheduleDeliveries(tx *gorm.DB, t uuid.UUID, deliveries []deliveryTime) error {
	if len(deliveries) == 0 {
		return nil
	}
	now := s.now()
	first := deliveries[0].due
	trace := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(tx.Statement.Context, trace)
	args := make([]any, 0, len(deliveries)*9)
	for _, d := range deliveries {
		if d.due.Before(first) {
			first = d.due
		}
		args = append(args, s.ids.New(), t, d.group, d.due, nullable(trace["traceparent"]),
			now, now, system, system)
	}
	values := strings.TrimSuffix(strings.Repeat("(?,?,'deliver',?,?,?,0,?,?,?,?),", len(deliveries)), ",")
	q := tx.Exec(`INSERT INTO notify_work
 (id,tenant_id,kind,object_id,due_at,trace_parent,generation,created_at,updated_at,created_by,updated_by)
 VALUES `+values+` ON CONFLICT(tenant_id,kind,object_id) DO UPDATE SET
 due_at=LEAST(notify_work.due_at,EXCLUDED.due_at),updated_at=EXCLUDED.updated_at
 WHERE notify_work.finished_at IS NULL`, args...)
	if q.Error != nil {
		return q.Error
	}
	if q.RowsAffected != int64(len(deliveries)) {
		return biz.ErrConflict
	}
	return s.notifyEarlier(tx, t, first)
}

// Seal 在投递前关闭开放桶，后续到达的成员必须使用新桶。
func (s *Store) Seal(ctx context.Context, t, id uuid.UUID) error {
	tx, err := s.tx(ctx, t)
	if err != nil {
		return err
	}
	return changed(tx.Exec("UPDATE notify_batch SET sealed=true,updated_at=? WHERE tenant_id=? AND id=?",
		s.now(), t, id))
}
