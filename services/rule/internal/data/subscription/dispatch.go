package subscription

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"buf.build/go/protovalidate"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

type dispatch struct {
	ObservedBytes                                                                                int64
	AcceptedAt, IndexSloAt                                                                       time.Time
	ID, TenantID, SubscriptionID, ActionID                                                       string
	OwnerAuth, SourceAuth, StreamEpoch, Traceparent, State                                       string
	SubscriptionRevision, StreamCreatedNs, PublishSeq, ObservedSeq, Position, WireBytes, Attempt int64
	WireCipher, WireDigest                                                                       []byte
	EventTime, Deadline, ExpireAt, CreatedAt, ObservedAt                                         time.Time
}

const dispatchColumns = `id,tenant_id,subscription_id,action_id,owner_auth::text,source_auth::text,
    stream_epoch,traceparent,state,subscription_revision,stream_created_ns,publish_seq,observed_seq,
    position,wire_bytes,attempt,wire_cipher,wire_digest,event_time,deadline,expire_at,created_at,observed_at,
    observed_bytes,accepted_at,index_slo_at`

func (d *dispatch) key() biz.Key { return biz.Key{Tenant: d.TenantID, Subscription: d.SubscriptionID} }

func (d *dispatch) entry() (biz.Entry, error) {
	r := entryRow{
		OwnerAuth: d.OwnerAuth, SourceAuth: d.SourceAuth, SubscriptionRevision: d.SubscriptionRevision,
		Position: d.Position, StreamSeq: d.PublishSeq, StreamCreatedNs: d.StreamCreatedNs, StreamEpoch: d.StreamEpoch,
		ActionID: d.ActionID, DispatchID: d.ID, WireDigest: d.WireDigest, CreatedAt: d.CreatedAt, ExpireAt: d.ExpireAt,
	}
	if d.ObservedSeq == d.PublishSeq {
		r.PublishedAt = d.ObservedAt
	}
	return r.build()
}

func (d *dispatch) validate() error {
	e, err := d.entry()
	if err != nil {
		return err
	}
	if sha256.Sum256(d.WireCipher) != e.Wire {
		return biz.ErrUnavailable
	}
	msg := &eventv1.SubscriptionMessage{}
	if err := proto.Unmarshal(d.WireCipher, msg); err != nil {
		return biz.ErrUnavailable
	}
	if err := protovalidate.Validate(msg); err != nil {
		return biz.ErrUnavailable
	}
	if !matches(d.key(), e, msg, e.Published) || !d.EventTime.Equal(msg.GetEventTime().AsTime()) ||
		!d.Deadline.Equal(msg.GetDeadline().AsTime()) {
		return biz.ErrUnavailable
	}
	return nil
}

// 一次抢占只持有待办行，提交后再做网络调用。到期后允许其他副本按同一消息标识接管。
func (s *Store) claim(ctx context.Context, tenant string) (*dispatch, error) {
	var item *dispatch
	_, listed := s.Quotas[tenant]
	err := s.tx(ctx, tenant, true, func(_ context.Context, tx *gorm.DB) error {
		now := s.now()
		var d dispatch
		q := tx.Raw(`SELECT `+dispatchColumns+` FROM rule_sub_dispatch
            WHERE tenant_id=? AND completed_at IS NULL AND retry_at<=?
            AND (? OR state='INDEXING' OR expire_at<=? OR deadline<=?)
            ORDER BY retry_at,id LIMIT 1 FOR UPDATE SKIP LOCKED`,
			tenant, now, listed && s.Gate.Publish(tenant), now, now).Scan(&d)
		if q.Error != nil || q.RowsAffected == 0 {
			return db.MapError(q.Error)
		}
		d.Attempt++
		err := cas(tx.Exec(`UPDATE rule_sub_dispatch SET attempt=?,retry_at=?,updated_at=?,updated_by=?
            WHERE tenant_id=? AND id=? AND completed_at IS NULL`,
			d.Attempt, now.Add(5*time.Second), now, system, tenant, d.ID))
		if err != nil {
			return err
		}
		item = &d
		return nil
	})
	if err != nil {
		return nil, err
	}
	return item, nil
}

type locked struct {
	budget  capacity
	outcome *outcome
	tx      *gorm.DB
	st      biz.Snapshot
	item    dispatch
	now     time.Time
}

func (s *Store) locked(ctx context.Context, k biz.Key, id string, fn func(*locked) error) error {
	var metric *outcome
	err := s.tx(ctx, k.Tenant, true, func(_ context.Context, tx *gorm.DB) error {
		l := &locked{tx: tx, now: s.now(), budget: capacityFor(len(s.Quotas))}
		if err := lockBudget(tx, k.Tenant, l.now); err != nil {
			return err
		}
		query := `SELECT ` + dispatchColumns + ` FROM rule_sub_dispatch
            WHERE tenant_id=? AND subscription_id=? AND id=?`
		if err := loadSubscription(tx, k, &l.st, l.now, true); err != nil {
			if !errors.Is(err, biz.ErrNotFound) {
				return err
			}
			// 删除后可能收到先前已对账的迟到副本。只允许核对持久终态，不得再取得或分配位置。
			query += " AND completed_at IS NOT NULL"
		}
		err := one(tx.Raw(query+" FOR UPDATE", k.Tenant, k.Subscription, id).Scan(&l.item))
		if err != nil {
			return err
		}
		l.now = s.now()
		if err := fn(l); err != nil {
			return err
		}
		metric = l.outcome
		return nil
	})
	if err == nil && metric != nil {
		s.Metrics.SubIndex(ctx, metric.state, metric.lag)
	}
	return err
}

// Tick 在任意 eval 副本上推进一条订阅待办。返回值表示本次是否取得工作。
func (s *Store) Tick(ctx context.Context, tenant string) (bool, error) {
	d, err := s.claim(ctx, tenant)
	if err != nil || d == nil {
		return false, err
	}
	if d.Traceparent != "" {
		ctx = propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": d.Traceparent})
	}
	return true, s.process(ctx, d)
}

func (s *Store) process(ctx context.Context, d *dispatch) error {
	now := s.now()
	if !now.Before(d.ExpireAt) {
		return s.closeDispatch(ctx, d, "EXPIRED", biz.GapAge)
	}
	if !now.Before(d.Deadline) {
		return s.closeDispatch(ctx, d, "FAILED", biz.GapIndex)
	}
	if err := d.validate(); err != nil {
		return err
	}
	e, err := d.entry()
	if err != nil {
		return err
	}
	p, err := s.authorize(ctx, d.key(), e, d.PublishSeq != 0)
	if errorx.IsReason(err, biz.ErrDenied.Reason()) {
		return s.closeDispatch(ctx, d, "SKIPPED", biz.GapRevoked)
	}
	if err != nil {
		return err
	}
	if d.PublishSeq != 0 {
		record, cause, err := s.exact(ctx, d.key(), e)
		if err != nil {
			return err
		}
		if cause != "" {
			return s.closeDispatch(ctx, d, "FAILED", cause)
		}
		if !p.live(s.now()) {
			return biz.ErrUnavailable
		}
		return s.observe(ctx, &record.Message, d.PublishSeq, record.PublishedAt, d.StreamCreatedNs)
	}
	if d.StreamEpoch != s.Epoch {
		return biz.ErrUnavailable
	}
	return s.publish(ctx, d, p)
}

func (s *Store) publish(ctx context.Context, d *dispatch, p permission) error {
	created, err := s.Bus.SubCreated(ctx)
	if err != nil {
		return biz.ErrUnavailable.WithCause(err)
	}
	d.StreamCreatedNs = created.UnixNano()
	err = s.locked(ctx, d.key(), d.ID, func(l *locked) error { return s.prepare(l, d) })
	if errors.Is(err, biz.ErrDisabled) {
		return s.closeDispatch(ctx, d, "SKIPPED", biz.GapRevoked)
	}
	if err != nil {
		return err
	}
	now := s.now()
	if !s.Gate.Publish(d.TenantID) || !p.live(now) || !now.Before(d.Deadline) {
		return biz.ErrUnavailable
	}
	send, cancel := context.WithTimeout(ctx, min(2*time.Second, d.Deadline.Sub(now), d.ExpireAt.Sub(now)))
	defer cancel()
	tenant, _ := idgen.Parse(d.TenantID)
	sub, _ := idgen.Parse(d.SubscriptionID)
	action, _ := idgen.Parse(d.ActionID)
	ack, err := s.Publisher.Publish(send, mq.Event{
		Subject: mq.SubSubject(tenant, sub), Type: mq.CETypeSubscriptionPublished,
		Source: mq.SourceOf("rule"), Tenant: tenant, ID: action, Time: d.EventTime, Data: d.WireCipher,
	})
	if err != nil {
		return biz.ErrUnavailable.WithCause(err)
	}
	seq, err := sequence(ack.Sequence)
	if err != nil {
		return err
	}
	latest, err := s.Bus.SubCreated(ctx)
	if err != nil || !latest.Equal(created) || ack.Stream != mq.StreamSub {
		return biz.ErrUnavailable.WithCause(err)
	}
	return s.locked(ctx, d.key(), d.ID, func(l *locked) error {
		return l.publish(d, seq)
	})
}

func (s *Store) prepare(l *locked, d *dispatch) error {
	if !s.Gate.Publish(d.TenantID) {
		return biz.ErrDenied
	}
	current := &l.item
	if current.State != "WAITING" || current.Attempt != d.Attempt {
		return biz.ErrConflict
	}
	if !l.st.Sub.Enabled || l.st.Sub.Revision != d.SubscriptionRevision ||
		!l.now.Before(current.ExpireAt) {
		return biz.ErrDisabled
	}
	if current.StreamCreatedNs != 0 && current.StreamCreatedNs != d.StreamCreatedNs {
		return biz.ErrUnavailable
	}
	// 按原意图重发也计入实际存储风险。授权后才签出，避免锁内依赖网络。
	if d.Attempt > 1 {
		if err := s.charge(l.tx, d.key(), s.Quotas[d.TenantID], d.WireBytes, l.now, false); err != nil {
			return err
		}
	}
	if err := cas(l.tx.Exec(`UPDATE rule_sub_head SET stream_created_ns=?,updated_at=?,updated_by=?
        WHERE tenant_id=? AND subscription_id=? AND stream_epoch=? AND stream_created_ns IN (0,?)`,
		d.StreamCreatedNs, l.now, system, d.TenantID, d.SubscriptionID, d.StreamEpoch, d.StreamCreatedNs)); err != nil {
		return err
	}
	return cas(l.tx.Exec(`UPDATE rule_sub_dispatch SET stream_created_ns=?,updated_at=?,updated_by=?
        WHERE tenant_id=? AND id=? AND attempt=? AND state='WAITING'`,
		d.StreamCreatedNs, l.now, system, d.TenantID, d.ID, d.Attempt))
}
