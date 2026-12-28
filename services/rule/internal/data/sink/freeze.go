package sink

import (
	"context"
	"crypto/sha256"
	"time"

	"buf.build/go/protovalidate"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/egress"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

var _ wf.Destination = (*Store)(nil)

type payload struct {
	PartitionKey [32]byte
	Body         []byte
	Signature    string
}

type frozen struct {
	target      *biz.Target
	route       biz.Route
	wire        []byte
	item        sealed
	digest      [32]byte
	length      int
	traceParent string
	now         time.Time
}

func (s *Store) active(tx *gorm.DB, tenant, target string, revision int64) (*biz.Target, error) {
	if !biz.Allowed(s.External, tenant, biz.Send) {
		return nil, biz.ErrDenied
	}
	r := s.Registry[tenant]
	if r.Group == "" {
		return nil, biz.ErrUnverified
	}
	var routeID string
	if err := found(tx.Raw(`SELECT id FROM rule_sink_route WHERE tenant_id=? AND group_name=?
        AND route_revision=? AND slots=? FOR SHARE`, tenant, r.Group, r.Revision, r.Slots).Scan(&routeID)); err != nil {
		return nil, err
	}
	t, err := s.load(tx, biz.Actor{Tenant: tenant, All: true}, target, true)
	if err != nil {
		return nil, err
	}
	if t.State != biz.Active || !t.Approved(r) || t.ActiveRevision != revision || t.Circuit == biz.Blocked {
		return nil, biz.ErrState
	}
	if _, err := r.Match(t.Published, false); err != nil {
		return nil, err
	}
	return t, nil
}

// Freeze 仅使用已有租户事务。配额、映射和策略拒绝在创建意图前返回，只影响本动作。
// 当预算已经扣减，后续持久化冲突必须让上层回滚，避免仅扣预算却丢失意图。
func (s *Store) Freeze(ctx context.Context, a wf.Dispatch) error {
	tx, ok := s.DB.Tx(ctx)
	if tenant, _ := db.TenantFrom(ctx); !ok || tenant != a.TenantID || db.IsPlatform(ctx) {
		return biz.ErrDenied
	}
	t, err := s.active(tx, a.TenantID, a.DestinationID, a.TargetRevision)
	if err != nil {
		return err
	}
	now := s.now()
	if a.EventTime.IsZero() || !now.Before(a.Deadline) || !validID(a.ActionID) ||
		!validID(a.DispatchID) || !validID(a.Grant.ID) {
		return biz.ErrState
	}
	if a.Deadline.After(now.Add(time.Hour)) {
		a.Deadline = now.Add(time.Hour)
	}
	a.EventTime = a.EventTime.UTC().Truncate(time.Microsecond)
	a.Deadline = a.Deadline.UTC().Truncate(time.Microsecond)
	f, err := s.freeze(tx, &a, t, now)
	if err != nil {
		return err
	}
	h := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, h)
	f.traceParent = h.Get("traceparent")
	if err := s.adjust(tx, a.TenantID, t.ID, int64(len(f.item.Cipher)), 1, 1); err != nil {
		return err
	}
	return f.persist(tx, &a)
}

func (s *Store) freeze(tx *gorm.DB, a *wf.Dispatch, t *biz.Target, now time.Time) (frozen, error) {
	f := frozen{target: t, route: s.Registry[a.TenantID], now: now}
	body, err := t.Published.Project(a.Payload, biz.Content{
		MessageID: a.ActionID, TargetID: t.ID,
		TargetRevision: t.ActiveRevision, EventTime: a.EventTime,
	})
	if err != nil {
		return f, err
	}
	defer clear(body)
	var row sealed
	if err := found(tx.Raw(`SELECT id,secret_cipher AS cipher FROM rule_sink_credential
        WHERE tenant_id=? AND target_id=? AND target_revision=? AND credential_version=? AND state='ACTIVE'`,
		a.TenantID, t.ID, t.ActiveRevision, t.ActiveCredential).Scan(&row)); err != nil {
		return f, err
	}
	var cred biz.Credential
	defer cred.Clear()
	if err := s.open(a.TenantID, "rule_sink_credential", "secret", row, &cred); err != nil {
		return f, err
	}
	if !cred.ValidFor(t.Published.Protocol) {
		return f, biz.ErrCorrupt
	}
	fixed := payload{Body: body, Signature: egress.Sign(cred.SigningKey, now, body)}
	if t.Published.Protocol == biz.Kafka {
		kind, id := a.ObjectType, a.ObjectID
		if kind == "DEVICE" || kind == "" {
			kind, id = "DEVICE", a.DeviceID
		}
		fixed.PartitionKey = sha256.Sum256([]byte(a.TenantID + "/" + t.ID + "/" + kind + "/" + id))
	}
	f.item, err = s.sealAs(a.TenantID, "rule_sink_dispatch", "payload", a.DispatchID, fixed)
	if err != nil {
		return f, err
	}
	f.digest, f.length = sha256.Sum256(body), len(body)
	f.wire, err = f.pointer(a)
	return f, err
}

func (f *frozen) pointer(a *wf.Dispatch) ([]byte, error) {
	v := &eventv1.SinkDelivery{
		TenantId: a.TenantID, TenantEpoch: a.Grant.TenantEpoch, DispatchId: a.DispatchID, ActionId: a.ActionID,
		ExecutionId: a.ExecutionID, BindingId: a.BindingID, BindingRevision: a.BindingRevision, VersionId: a.VersionID,
		InputMid: a.InputMID, RootMid: a.RootMID, CausationMid: a.CausationMID, Hop: a.Hop,
		EventTime: timestamppb.New(a.EventTime), Deadline: timestamppb.New(a.Deadline),
		ProductId: a.ProductID, DeviceId: a.DeviceID, ObjectType: a.ObjectType, ObjectId: a.ObjectID,
		TargetId: f.target.ID, TargetRevision: f.target.ActiveRevision, Group: f.route.Group,
		RouteRevision: f.route.Revision, PayloadDigest: f.digest[:],
	}
	if a.ObjectType == "DEVICE" || a.ObjectType == "" && a.DeviceID != "" {
		v.ObjectType, v.ObjectId = "", ""
	} else {
		v.ProductId, v.DeviceId = "", ""
	}
	if err := protovalidate.Validate(v); err != nil {
		return nil, biz.ErrState
	}
	body, err := (proto.MarshalOptions{Deterministic: true}).Marshal(v)
	if err != nil || len(body) > 4096 {
		return nil, biz.ErrCorrupt
	}
	return body, nil
}

func (f *frozen) persist(tx *gorm.DB, a *wf.Dispatch) error {
	var seq struct{ SequenceNo, LastNS int64 }
	t := f.target
	err := updated(tx.Raw(`UPDATE rule_sink_runtime SET sequence_no=sequence_no+1,last_ns=GREATEST(last_ns+1,?),
        updated_at=?,updated_by=? WHERE tenant_id=? AND target_id=? AND group_name=? AND send_epoch=?
        AND target_revision=? AND is_enabled AND circuit<>'BLOCKED' RETURNING sequence_no,last_ns`,
		f.now.UnixNano(), f.now, system, a.TenantID, t.ID, f.route.Group, t.SendEpoch, t.ActiveRevision).Scan(&seq))
	if err != nil {
		return err
	}
	wireDigest := sha256.Sum256(f.wire)
	return updated(tx.Table("rule_sink_dispatch").Create(map[string]any{
		"id": a.DispatchID, "tenant_id": a.TenantID, "group_name": f.route.Group, "route_revision": f.route.Revision,
		"policy_revision": f.route.PolicyRevision, "target_id": t.ID, "target_revision": t.ActiveRevision,
		"send_epoch": t.SendEpoch, "action_id": a.ActionID, "grant_id": a.Grant.ID, "trace_parent": f.traceParent,
		"sequence_no": seq.SequenceNo, "write_ns": seq.LastNS, "signature_version": t.ActiveCredential,
		"is_queryable": t.Published.Queryable(), "is_deduplicated": t.Published.DedupMode != biz.NoDedup,
		"wire": f.wire, "wire_digest": wireDigest[:], "payload_cipher": f.item.Cipher, "key_version": f.item.Version,
		"payload_digest": f.digest[:], "payload_size": f.length, "reserved_bytes": len(f.item.Cipher),
		"event_time": a.EventTime, "deadline": a.Deadline, "state": "PENDING", "reason": "", "publish_seq": 0,
		"has_uncertain": false, "replay_count": 0, "lease_generation": 0,
		"stream_created_ns": f.route.StreamCreatedNS,
		"next_attempt_at":   f.now, "transport_revision": 1, "applied_revision": 0,
		"created_at": f.now, "updated_at": f.now, "created_by": system, "updated_by": system,
	}))
}
