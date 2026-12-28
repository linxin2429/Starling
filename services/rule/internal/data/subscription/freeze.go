package subscription

import (
	"context"
	"crypto/sha256"
	"math"
	"time"

	"buf.build/go/protovalidate"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

var _ wf.Destination = (*Store)(nil)

const (
	maxWire          = 48 << 10
	envelopeOverhead = 1536
)

type origin struct {
	Permissions    []string
	Source         biz.Source
	Grant, Segment string
	Epochs         biz.Epochs
}

type frozen struct {
	dispatch             *wf.Dispatch
	owner, source, trace string
	expires, created     time.Time
	body                 []byte
	digest               biz.Hash
	version              uint32
	bytes                int64
}

// Prepare 只在外层事务开始前预热数据密钥。
func (s *Store) Prepare(ctx context.Context, tenantID string) error {
	if err := s.Envelope.Prepare(ctx, tenantID); err != nil {
		return biz.ErrUnavailable.WithCause(err)
	}
	return nil
}

func validDispatch(a *wf.Dispatch) bool {
	return a.Kind == string(ruleengine.Subscription) && validID(a.DestinationID) && validID(a.ActionID) &&
		validID(a.DispatchID) && validID(a.Grant.ID)
}

// Freeze 只在原动作的同一租户事务内完成边界复核、密封和扣费。敏感正文不进入索引表。
func (s *Store) Freeze(ctx context.Context, a wf.Dispatch) error {
	tx, ok := s.DB.Tx(ctx)
	if tenant, _ := db.TenantFrom(ctx); !ok || tenant != a.TenantID || db.IsPlatform(ctx) {
		return biz.ErrDenied
	}
	if !s.Gate.Publish(a.TenantID) {
		return biz.ErrDenied
	}
	if !validDispatch(&a) {
		return biz.ErrInvalid
	}
	now := s.now()
	a.Deadline = a.Deadline.UTC().Truncate(time.Microsecond)
	a.EventTime = a.EventTime.UTC().Truncate(time.Microsecond)
	if !now.Before(a.Deadline) || a.EventTime.IsZero() {
		return biz.ErrInvalid
	}
	q, ok := s.Quotas[a.TenantID]
	if !ok {
		return biz.ErrQuota
	}
	if err := lockBudget(tx, a.TenantID, now); err != nil {
		return err
	}
	k := biz.Key{Tenant: a.TenantID, Subscription: a.DestinationID}
	var st biz.Snapshot
	if err := loadSubscription(tx, k, &st, now, true); err != nil {
		return err
	}
	f, err := s.seal(ctx, &a, &st.Sub, now)
	if err != nil {
		return err
	}
	if err := s.charge(tx, k, q, f.bytes, now, true); err != nil {
		return err
	}
	return f.insert(tx, s.Epoch)
}

func (s *Store) seal(ctx context.Context, a *wf.Dispatch, sub *biz.Subscription, now time.Time) (frozen, error) {
	if !sub.Enabled || !sub.Owner.Epochs.Valid() || sub.Revision != a.TargetRevision {
		return frozen{}, biz.ErrDisabled
	}
	grant := a.Grant
	info := origin{
		Permissions: sub.Permissions("rule:subscription:enable"),
		Source:      biz.Source{Kind: a.SourceKind, Product: a.ProductID},
		Grant:       grant.ID, Segment: a.MembershipSegmentID,
		Epochs: biz.Epochs{Tenant: grant.TenantEpoch, Principal: grant.PrincipalEpoch, Grant: grant.GrantEpoch},
	}
	if !info.Epochs.Valid() || info.Epochs.Tenant != sub.Owner.Epochs.Tenant {
		return frozen{}, biz.ErrDenied
	}
	if info.Source.Kind == "RAW" {
		info.Source.TopicClass = a.TopicClass
	}
	if err := sub.Accept(info.Source, a.ContentType, a.Payload); err != nil {
		return frozen{}, err
	}
	owner, err := encode(sub.Owner)
	if err != nil {
		return frozen{}, err
	}
	source, err := encode(info)
	if err != nil {
		return frozen{}, err
	}
	cipher, version, err := s.Envelope.EncryptCached(aad(a.TenantID, a.DispatchID), a.Payload)
	if err != nil {
		return frozen{}, biz.ErrUnavailable.WithCause(err)
	}
	if version > math.MaxInt32 {
		return frozen{}, biz.ErrUnavailable
	}
	expires := now.Add(sub.Retention.Duration)
	msg := buildMessage(a, sub.Schema, expires, cipher)
	if err := protovalidate.Validate(msg); err != nil {
		return frozen{}, biz.ErrInvalid.WithCause(err)
	}
	body, err := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	if err != nil {
		return frozen{}, biz.ErrInvalid.WithCause(err)
	}
	if len(body)+envelopeOverhead > maxWire {
		return frozen{}, biz.ErrInvalid
	}
	h := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, h)
	return frozen{
		dispatch: a, owner: owner, source: source, trace: h.Get("traceparent"),
		expires: expires, created: now, body: body, digest: sha256.Sum256(body), version: version,
		bytes: int64(len(body) + envelopeOverhead),
	}, nil
}

func aad(tenant, id string) crypto.AAD {
	return crypto.AAD{TenantID: tenant, Table: "rule_sub_dispatch", Column: "wire", RowID: id}
}

func buildMessage(a *wf.Dispatch, schema int64, expires time.Time, cipher []byte) *eventv1.SubscriptionMessage {
	h := sha256.Sum256(cipher)
	msg := &eventv1.SubscriptionMessage{
		TenantId: a.TenantID, TenantEpoch: a.Grant.TenantEpoch, DispatchId: a.DispatchID, ActionId: a.ActionID,
		ExecutionId: a.ExecutionID, BindingId: a.BindingID, BindingRevision: a.BindingRevision,
		VersionId: a.VersionID, InputMid: a.InputMID, RootMid: a.RootMID, CausationMid: a.CausationMID, Hop: a.Hop,
		EventTime: timestamppb.New(a.EventTime), Deadline: timestamppb.New(a.Deadline),
		SubscriptionId: a.DestinationID, SubscriptionRevision: a.TargetRevision, SchemaRevision: schema,
		ContentType: a.ContentType, PayloadCipher: cipher, PayloadDigest: h[:], ExpireTime: timestamppb.New(expires),
	}
	if a.DeviceID != "" {
		msg.ProductId, msg.DeviceId = a.ProductID, a.DeviceID
	} else {
		msg.ObjectType, msg.ObjectId = a.ObjectType, a.ObjectID
	}
	return msg
}

func (f *frozen) insert(tx *gorm.DB, epoch string) error {
	a := f.dispatch
	return db.MapError(tx.Exec(`INSERT INTO rule_sub_dispatch (
        id,tenant_id,subscription_id,action_id,subscription_revision,owner_auth,source_auth,
        wire_cipher,wire_digest,wire_bytes,key_version,traceparent,event_time,deadline,expire_at,stream_epoch,
        stream_created_ns,state,reason,retry_at,attempt,revision,created_at,updated_at,created_by,updated_by)
        VALUES (?,?,?,?,?,?::jsonb,?::jsonb,?,?,?,?,?,?,?,?,?,0,'WAITING','',?,0,1,?,?,?,?)`,
		a.DispatchID, a.TenantID, a.DestinationID, a.ActionID, a.TargetRevision, f.owner, f.source,
		f.body, f.digest[:], f.bytes, f.version, f.trace, a.EventTime, a.Deadline, f.expires, epoch,
		f.created, f.created, f.created, system, system).Error)
}
