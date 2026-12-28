package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"reflect"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/notifyclient"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

type replay struct {
	id, state string
	approval  biz.Repair
	number    int64
	message   nats.Msg
	digest    []byte
}

func (r *Repository) hasRepair(ctx context.Context, a biz.Repair) (bool, error) {
	var b []byte
	err := r.tx(ctx).Raw(`SELECT approval FROM alarm_replay WHERE tenant_id=? AND approval_id=?`,
		tenantID(ctx), a.ApprovalID).Row().Scan(&b)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var existing biz.Repair
	if decode(b, &existing) != nil || existing != a {
		return false, biz.ErrConflict
	}
	return true, nil
}

func (r *Repository) lockOriginal(ctx context.Context, a biz.Repair) (replay, error) {
	var v replay
	v.approval = a
	n, err := r.Notification(ctx, a.NotificationID, biz.Exclusive)
	if err != nil {
		return v, err
	}
	if !a.Allows(n, r.now()) {
		return v, biz.ErrDenied
	}
	var published time.Time
	var headers, body []byte
	err = r.tx(ctx).Raw(`SELECT n.body,n.request_digest,m.subject,m.headers,m.payload,m.published_at
  FROM alarm_notification n JOIN mq_outbox m ON n.tenant_id=m.tenant_id AND n.outbox_id=m.id
  WHERE n.id=? AND n.tenant_id=? AND m.id=? AND m.dead_at IS NULL AND m.published_at IS NOT NULL
  AND m.ce_type=? FOR SHARE OF m`, n.ID, tenantID(ctx), a.OriginalMid, mq.CETypeNotificationRequested).
		Row().Scan(&body, &v.digest, &v.message.Subject, &headers, &v.message.Data, &published)
	if err != nil {
		return v, missing(err)
	}
	if published.UnixMilli() > a.CheckedAtMS || !bytes.Equal(body, v.message.Data) {
		return v, biz.ErrHistory
	}
	if err := decode(headers, &v.message.Header); err != nil {
		return v, err
	}
	if !v.validMessage(n) || !v.validPayload(n) {
		return v, biz.ErrHistory
	}
	return v, nil
}

func (v replay) validMessage(n biz.Notification) bool {
	m := mq.Message{Subject: v.message.Subject, Header: v.message.Header, Data: v.message.Data}
	if m.Subject != mq.NotifySubject(uuid.MustParse(n.TenantID), "request") || m.Source() != "/iot/alarm" ||
		m.ID() != n.Mid || m.Tenant().String() != n.TenantID || m.Type() != mq.CETypeNotificationRequested ||
		!m.Time().Equal(n.OccurredAt.Truncate(time.Millisecond)) {
		return false
	}
	_, err := mq.ReplayMessage(&v.message, 1)
	return err == nil
}

func (v replay) validPayload(n biz.Notification) bool {
	digest := sha256.Sum256(v.message.Data)
	if hex.EncodeToString(digest[:]) != v.approval.WireDigest {
		return false
	}
	want := request(n)
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(want)
	if err != nil || !bytes.Equal(b, v.message.Data) {
		return false
	}
	sum, err := notifyclient.Digest(want)
	return err == nil && bytes.Equal(sum[:], n.Digest) && bytes.Equal(v.digest, n.Digest)
}

func (v replay) matches(original replay) bool {
	return v.approval == original.approval && v.message.Subject == original.message.Subject &&
		bytes.Equal(v.digest, original.digest) && bytes.Equal(v.message.Data, original.message.Data) &&
		reflect.DeepEqual(v.message.Header, original.message.Header)
}

func (r *Repository) authorizeReplay(ctx context.Context, a biz.Repair, until time.Time) error {
	v, err := r.lockOriginal(ctx, a)
	if err != nil {
		return err
	}
	if exists, err := r.hasRepair(ctx, a); exists || err != nil {
		return err
	}
	var pending bool
	err = r.tx(ctx).Raw(`SELECT coalesce(max(replay_no),0)+1, coalesce(bool_or(state='PENDING'),false)
 FROM alarm_replay WHERE tenant_id=? AND original_mid=?`, tenantID(ctx), a.OriginalMid).Row().Scan(&v.number, &pending)
	if err != nil {
		return err
	}
	if pending || v.number < 1 {
		return biz.ErrConflict
	}
	approval, err := encode(a)
	if err != nil {
		return err
	}
	headers, err := encode(v.message.Header)
	if err != nil {
		return err
	}
	v.id = r.id()
	now := r.now()
	if !now.Before(until) {
		return biz.ErrDenied
	}
	row := map[string]any{
		"original_mid": a.OriginalMid, "original_subject": v.message.Subject, "reference_id": a.NotificationID,
		"digest": v.digest, "headers": string(headers), "body": v.message.Data, "approval_id": a.ApprovalID,
		"approval": string(approval), "replay_no": v.number, "state": "PENDING", "next_attempt_at": now,
	}
	if err := r.store(ctx, "alarm_replay", v.id, system, row, true); err != nil {
		return err
	}
	if err := r.Enqueue(ctx, biz.RepairTask, a.ApprovalID, v.number, now); err != nil {
		return err
	}
	return r.repairAudit(ctx, v, "APPROVED")
}

func (r *Repository) replay(ctx context.Context, w biz.Work) (replay, error) {
	var item replay
	item.number = w.Version
	var approval, headers []byte
	err := r.tx(ctx).Raw(`SELECT id,state,approval,digest,original_subject,headers,body FROM alarm_replay
 WHERE tenant_id=? AND approval_id=? AND replay_no=?`, tenantID(ctx), w.TargetID, w.Version).
		Row().Scan(&item.id, &item.state, &approval, &item.digest, &item.message.Subject, &headers, &item.message.Data)
	if err != nil {
		return item, missing(err)
	}
	if err := decode(approval, &item.approval); err != nil {
		return item, err
	}
	if err := decode(headers, &item.message.Header); err != nil {
		return item, err
	}
	a := item.approval
	if a.Tenant != w.TenantID || a.ApprovalID != w.TargetID || a.Validate() != nil {
		return item, biz.ErrDenied
	}
	return item, nil
}

func (r *Repository) ackReplay(ctx context.Context, v replay, state string, seq int64) error {
	now := r.now()
	a := v.approval
	var sent *time.Time
	if seq > 0 {
		sent = &now
	}
	q := r.tx(ctx).Exec(`UPDATE alarm_replay SET
	state=?,updated_at=?,next_attempt_at=NULL,published_at=?,pub_seq=nullif(?,0)
 WHERE tenant_id=? AND id=? AND state='PENDING'`, state, now, sent, seq, tenantID(ctx), v.id)
	if err := changed(q); err != nil {
		return err
	}
	if seq > 0 {
		n, err := r.Notification(ctx, a.NotificationID, biz.Exclusive)
		if err != nil {
			return err
		}
		if n.Delivery.Revision == 0 {
			n.NextCheck = now
			if err := r.SaveReceipt(ctx, n, false); err != nil {
				return err
			}
		}
		if err := r.Enqueue(ctx, biz.TrackReceipt, a.NotificationID, 1, now); err != nil {
			return err
		}
	}
	return r.repairAudit(ctx, v, state)
}

func (r *Repository) repairAudit(ctx context.Context, v replay, state string) error {
	h, err := biz.Digest(v.approval)
	if err != nil {
		return err
	}
	return r.RecordAudit(ctx, biz.Audit{
		Command: biz.Command{
			TenantID: tenantID(ctx), Actor: system, ID: v.approval.ApprovalID,
			Entity: "notification", Action: "repair", Digest: h, Method: "internal.alarm.repair",
		},
		State: state, Revision: v.number,
	})
}
