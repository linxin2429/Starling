package subscription

import (
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"time"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/inbox"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

const durable = "rule-sub-index"

// Consumer 创建唯一的内部 durable，确认只说明索引接收事务提交，不能推进应用游标。
func (s *Store) Consumer() (*mq.Consumer, error) {
	return mq.NewConsumer(s.Bus, mq.ConsumerSpec{
		Service: "rule", Durable: durable, Streams: []string{mq.StreamSub}, FilterSubjects: []string{mq.SubFilter()},
		AckWait: 30 * time.Second, HandlerTimeout: 10 * time.Second, MaxDeliver: 5,
		BatchSize: 64, Concurrency: 16, MaxAckPending: 4096, Handler: s.handle,
	})
}

func sequence(seq uint64) (int64, error) {
	if seq == 0 || seq > math.MaxInt64 {
		return 0, biz.ErrUnavailable
	}
	return int64(seq), nil
}

func (s *Store) handle(ctx context.Context, d *mq.Delivery) error {
	seq, err := sequence(d.Sequence())
	if d.Stream() != mq.StreamSub || err != nil || d.PublishedAt().IsZero() {
		return mq.Permanent(biz.ErrInvalid)
	}
	if kind := d.Type(); kind != "" && kind != mq.CETypeSubscriptionPublished {
		log.From(ctx).WarnContext(ctx, "跳过无法识别的托管订阅消息类型", "stream", mq.StreamSub, "sequence", seq)
		return mq.ErrSkip
	}
	created, err := s.Bus.SubCreated(ctx)
	if err != nil {
		return mq.Hold(biz.ErrUnavailable.WithCause(err))
	}
	err = s.observe(ctx, &d.Message, seq, d.PublishedAt(), created.UnixNano())
	if errors.Is(err, biz.ErrInvalid) || errors.Is(err, biz.ErrNotFound) {
		return mq.Permanent(biz.ErrInvalid)
	}
	return err
}

func (s *Store) observe(ctx context.Context, msg *mq.Message, seq int64, published time.Time, createdNS int64) error {
	m, err := parse(msg)
	if err != nil {
		return err
	}
	k := biz.Key{Tenant: m.GetTenantId(), Subscription: m.GetSubscriptionId()}
	// 已从发布许可清单移除的租户也需要核销原始 PG 意图，核销不能触发新的对外投递。
	seen := observation{
		body: m, hash: sha256.Sum256(msg.Data), seq: seq, cost: measured(msg),
		at: published.UTC().Truncate(time.Microsecond), createdNS: createdNS, epoch: s.Epoch,
	}
	return s.locked(ctx, k, m.GetDispatchId(), func(l *locked) error { return l.merge(ctx, &seen) })
}

type observation struct {
	body                 *eventv1.SubscriptionMessage
	hash                 biz.Hash
	seq, cost, createdNS int64
	at                   time.Time
	epoch                string
}

func (l *locked) merge(ctx context.Context, seen *observation) error {
	d := &l.item
	e, err := d.entry()
	if err != nil {
		return err
	}
	if d.StreamEpoch != seen.epoch || d.StreamCreatedNs != seen.createdNS {
		return biz.ErrUnavailable
	}
	if e.Wire != seen.hash || !matches(d.key(), e, seen.body, e.Published) || seen.cost > d.WireBytes {
		return biz.ErrInvalid
	}
	id, _ := idgen.Parse(d.ActionID)
	first, err := inbox.MarkTx(ctx, l.tx, durable, id)
	if err != nil {
		return db.MapError(err)
	}
	return l.saveObservation(seen, first)
}

func (l *locked) saveObservation(seen *observation, first bool) error {
	d := &l.item
	if d.State != "INDEXING" && d.State != "WAITING" {
		return nil
	}
	// 同一消息 ID 的异序号副本不覆盖首个观察。正式序号明确后只承认该位置的精确读取。
	if d.PublishSeq != 0 && seen.seq != d.PublishSeq || !first && d.PublishSeq == 0 && d.ObservedSeq != 0 {
		return nil
	}
	d.ObservedSeq, d.ObservedAt, d.ObservedBytes = seen.seq, seen.at, seen.cost
	err := cas(l.tx.Exec(`UPDATE rule_sub_dispatch SET observed_seq=?,observed_at=?,
     observed_bytes=?,updated_at=?,updated_by=?
     WHERE tenant_id=? AND id=?`, seen.seq, seen.at, seen.cost, l.now, system, d.TenantID, d.ID))
	if err != nil || d.PublishSeq == 0 {
		return err
	}
	return l.complete()
}

func (l *locked) publish(attempt *dispatch, seq int64) error {
	d := &l.item
	if d.PublishSeq != 0 {
		return nil
	}
	if d.State != "WAITING" || d.Attempt != attempt.Attempt ||
		d.StreamCreatedNs != attempt.StreamCreatedNs || d.StreamEpoch != attempt.StreamEpoch {
		return biz.ErrConflict
	}
	if !l.now.Before(d.ExpireAt) || !l.now.Before(d.Deadline) {
		return l.terminate("EXPIRED", biz.GapAge)
	}
	if l.st.Head.Tail >= math.MaxInt64-1 {
		return biz.ErrQuota
	}
	l.st.Head.Tail++
	d.Position, d.PublishSeq, d.AcceptedAt = l.st.Head.Tail, seq, l.now
	floor := l.st.Sub.Retention.Floor(l.st.Head)
	err := cas(l.tx.Exec(`UPDATE rule_sub_head SET tail=?,retention_floor=?,
        revision=revision+1,updated_at=?,updated_by=?
        WHERE tenant_id=? AND subscription_id=? AND stream_created_ns=? AND stream_epoch=?`,
		d.Position, floor, l.now, system, d.TenantID, d.SubscriptionID, d.StreamCreatedNs, d.StreamEpoch))
	if err != nil {
		return err
	}
	err = cas(l.tx.Exec(`UPDATE rule_sub_dispatch SET publish_seq=?,position=?,state='INDEXING',accepted_at=?,
        retry_at=?,updated_at=?,updated_by=?,revision=revision+1
        WHERE tenant_id=? AND id=? AND state='WAITING' AND publish_seq IS NULL`,
		seq, d.Position, l.now, l.now, l.now, system, d.TenantID, d.ID))
	if err != nil {
		return err
	}
	d.State = "INDEXING"
	if err := l.index(); err != nil {
		return err
	}
	if err := l.budget.releasePending(l.tx, d.TenantID, d.WireBytes, l.now); err != nil {
		return err
	}
	if d.ObservedSeq == d.PublishSeq {
		return l.complete()
	}
	return nil
}

func (l *locked) index() error {
	d := &l.item
	return db.MapError(l.tx.Exec(`INSERT INTO rule_sub_entry
        (id,tenant_id,subscription_id,position,action_id,dispatch_id,subscription_revision,
        owner_auth,source_auth,stream_epoch,stream_created_ns,stream_seq,wire_digest,wire_bytes,
        expire_at,state,cause,created_at,updated_at,created_by,updated_by)
        VALUES (?,?,?,?,?,?,?,?::jsonb,?::jsonb,?,?,?,?,?,?,'INDEXING','',?,?,?,?)`,
		newID(l.now), d.TenantID, d.SubscriptionID, d.Position, d.ActionID, d.ID, d.SubscriptionRevision, d.OwnerAuth,
		d.SourceAuth, d.StreamEpoch, d.StreamCreatedNs, d.PublishSeq, d.WireDigest, d.WireBytes, d.ExpireAt,
		d.CreatedAt, l.now, system, system).Error)
}

func (l *locked) complete() error {
	d := &l.item
	if !l.now.Before(d.ExpireAt) {
		return l.terminate("EXPIRED", biz.GapAge)
	}
	if !l.now.Before(d.Deadline) {
		return l.terminate("FAILED", biz.GapIndex)
	}
	if d.Position < l.st.Head.Floor {
		return l.terminate("FAILED", biz.GapCount)
	}
	if d.PublishSeq <= 0 || d.ObservedSeq != d.PublishSeq || d.ObservedAt.IsZero() {
		return biz.ErrUnavailable
	}
	// 仅归还已核实正式位置的保守预留差额。未决发布和重复发送继续按上界计费。
	if d.ObservedBytes <= 0 || d.ObservedBytes > d.WireBytes {
		return biz.ErrUnavailable
	}
	if err := cas(l.tx.Exec(`UPDATE rule_sub_budget SET tokens=LEAST(?,tokens+?),updated_at=?,updated_by=?
    WHERE tenant_id=?`, burst, d.WireBytes-d.ObservedBytes, l.now, system, d.TenantID)); err != nil {
		return err
	}
	err := cas(l.tx.Exec(`UPDATE rule_sub_entry SET state='AVAILABLE',published_at=?,
    wire_bytes=?,updated_at=?,updated_by=?
        WHERE tenant_id=? AND subscription_id=? AND position=? AND stream_seq=? AND state='INDEXING'`,
		d.ObservedAt, d.ObservedBytes, l.now, system, d.TenantID, d.SubscriptionID, d.Position, d.PublishSeq))
	if err != nil {
		return err
	}
	err = cas(l.tx.Exec(`UPDATE rule_sub_head SET last_indexed_at=?,updated_at=?,updated_by=?
        WHERE tenant_id=? AND subscription_id=?`, l.now, l.now, system, d.TenantID, d.SubscriptionID))
	if err != nil {
		return err
	}
	return l.finish("SUCCEEDED", "")
}

func (s *Store) closeDispatch(ctx context.Context, d *dispatch, state string, cause biz.GapCause) error {
	err := s.locked(ctx, d.key(), d.ID, func(l *locked) error {
		if l.item.Attempt != d.Attempt || l.item.State != d.State {
			return biz.ErrConflict
		}
		return l.terminate(state, cause)
	})
	if err == nil && d.Position > 0 {
		s.Metrics.SubGap(ctx, gapLabel(cause))
	}
	return err
}

func (l *locked) terminate(state string, cause biz.GapCause) error {
	d := &l.item
	if d.Position == 0 {
		if err := l.budget.releasePending(l.tx, d.TenantID, d.WireBytes, l.now); err != nil {
			return err
		}
	} else {
		span := biz.Span{From: d.Position, Through: d.Position}
		if err := mark(l.tx, d.key(), &l.st, span, cause, l.now); err != nil {
			return err
		}
	}
	return l.finish(state, string(cause))
}

type outcome struct {
	state string
	lag   time.Duration
}

func (l *locked) finish(state, reason string) error {
	d := &l.item
	var settled *time.Time
	var met *bool
	if !d.AcceptedAt.IsZero() && d.IndexSloAt.IsZero() && state != "SKIPPED" {
		lag := l.now.Sub(d.AcceptedAt)
		success := state == "SUCCEEDED" && lag >= 0 && lag <= 2*time.Second
		settled, met = &l.now, &success
		l.outcome = &outcome{state: "error", lag: lag}
		if success {
			l.outcome.state = "ok"
		}
	}
	return cas(l.tx.Exec(`UPDATE rule_sub_dispatch SET state=?,reason=?,completed_at=?,wire_cipher=NULL,
     index_slo_at=COALESCE(index_slo_at,?),index_slo_met=COALESCE(index_slo_met,?),
     revision=revision+1,updated_at=?,updated_by=? WHERE tenant_id=? AND id=? AND completed_at IS NULL`,
		state, reason, l.now, settled, met, l.now, system, d.TenantID, d.ID))
}
