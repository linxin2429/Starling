package subscription

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"strings"
	"time"

	"buf.build/go/protovalidate"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

// 信任根是 PG 原意图的摘要。头、主题、业务键和不可变字节都应匹配。
func parse(msg *mq.Message) (*eventv1.SubscriptionMessage, error) {
	if len(msg.Data) > maxWire || len(msg.Data) == 0 {
		return nil, biz.ErrInvalid
	}
	m := &eventv1.SubscriptionMessage{}
	if err := msg.Unmarshal(m); err != nil {
		return nil, biz.ErrInvalid
	}
	if err := protovalidate.Validate(m); err != nil {
		return nil, biz.ErrInvalid
	}
	k := biz.Key{Tenant: m.GetTenantId(), Subscription: m.GetSubscriptionId()}
	if !validID(k.Tenant) || !validID(k.Subscription) || !validID(m.GetActionId()) || !validID(m.GetDispatchId()) {
		return nil, biz.ErrInvalid
	}
	tenant, _ := idgen.Parse(k.Tenant)
	sub, _ := idgen.Parse(k.Subscription)
	sum := sha256.Sum256(m.GetPayloadCipher())
	if msg.Subject != mq.SubSubject(tenant, sub) || !headers(msg, m) ||
		subtle.ConstantTimeCompare(sum[:], m.GetPayloadDigest()) != 1 {
		return nil, biz.ErrInvalid
	}
	return m, nil
}

func headers(msg *mq.Message, m *eventv1.SubscriptionMessage) bool {
	want := map[string]string{
		mq.HeaderTenant: m.GetTenantId(), mq.HeaderID: m.GetActionId(), mq.HeaderMsgID: m.GetActionId(),
		mq.HeaderSource: mq.SourceOf("rule"), mq.HeaderType: mq.CETypeSubscriptionPublished,
		mq.HeaderSpecVersion: mq.SpecVersion, mq.HeaderContentType: mq.ContentTypeProto,
		mq.HeaderTime: m.GetEventTime().AsTime().UTC().Format(mq.TimeLayout),
	}
	for name, value := range want {
		values := msg.Header[name]
		if len(values) != 1 || values[0] != value {
			return false
		}
	}

	for key := range msg.Header {
		if strings.EqualFold(key, mq.HeaderReplay) {
			return false
		}
		for canonical := range want {
			if key != canonical && strings.EqualFold(key, canonical) {
				return false
			}
		}
	}
	return measured(msg) <= maxWire
}

// 实测原始主题、消息体和线上的每一行消息头。文件记录固定开销另留 128 字节。
func measured(msg *mq.Message) int64 {
	size := int64(len(msg.Subject) + len(msg.Data) + 16 + 128)
	for key, values := range msg.Header {
		for _, v := range values {
			size += int64(len(key) + len(v) + 4)
		}
	}
	return size
}

func reference(k biz.Key, e biz.Entry) (mq.SubReference, error) {
	if !validID(k.Subscription) || !validID(k.Tenant) || !validID(e.Action) || e.Sequence <= 0 || e.CreatedNS <= 0 {
		return mq.SubReference{}, biz.ErrInvalid
	}
	tenant, _ := idgen.Parse(k.Tenant)
	sub, _ := idgen.Parse(k.Subscription)
	action, _ := idgen.Parse(e.Action)
	return mq.SubReference{
		Tenant: tenant, Subscription: sub, Action: action,
		Created: time.Unix(0, e.CreatedNS).UTC(), Sequence: uint64(e.Sequence),
	}, nil
}

func (s *Store) exact(ctx context.Context, k biz.Key, e biz.Entry) (*mq.SubRecord, biz.GapCause, error) {
	ref, err := reference(k, e)
	if err != nil {
		return nil, "", err
	}
	if e.StreamEpoch != s.Epoch {
		return s.restored(ctx, ref)
	}
	record, err := s.Bus.SubGet(ctx, ref)
	if errors.Is(err, mq.ErrSubMissing) {
		return nil, biz.GapEvicted, nil
	}
	if err != nil {
		return nil, "", biz.ErrUnavailable.WithCause(err)
	}
	if sha256.Sum256(record.Data) != e.Wire {
		return nil, "", biz.ErrUnavailable
	}
	return record, "", nil
}

// 已换代时只允许证明原位置确实丢失，绝不交付新代同序号上的数据。
func (s *Store) restored(ctx context.Context, ref mq.SubReference) (*mq.SubRecord, biz.GapCause, error) {
	current, err := s.Bus.SubCreated(ctx)
	if err != nil {
		return nil, "", biz.ErrUnavailable.WithCause(err)
	}
	ref.Created = current
	if _, err = s.Bus.SubGet(ctx, ref); errors.Is(err, mq.ErrSubMissing) {
		return nil, biz.GapRestore, nil
	}
	return nil, "", biz.ErrUnavailable.WithCause(err)
}

// Resolve 在事务外逐条验证物理存留及原授权。不能将切主、解密故障或调用失败报告为内容已丢失。
func (s *Store) Resolve(ctx context.Context, k biz.Key, e biz.Entry, decrypt bool) (biz.Evidence, error) {
	if !e.Ready || e.Missing != "" {
		return biz.Evidence{}, biz.ErrUnavailable
	}
	if !s.now().Before(e.Expires) {
		return biz.Evidence{Cause: biz.GapAge}, nil
	}
	record, cause, err := s.exact(ctx, k, e)
	if err != nil || cause != "" {
		return biz.Evidence{Cause: cause}, err
	}
	msg, err := parse(&record.Message)
	if err != nil || !matches(k, e, msg, record.PublishedAt) {
		return biz.Evidence{}, biz.ErrUnavailable
	}
	if !decrypt {
		return biz.Evidence{Expires: e.Expires}, nil
	}
	if !s.Gate.Deliver(k.Tenant) {
		return biz.Evidence{}, biz.ErrDenied
	}
	return s.reveal(ctx, k, e, msg, record.PublishedAt)
}

func (s *Store) reveal(ctx context.Context, k biz.Key, e biz.Entry, msg *eventv1.SubscriptionMessage,
	published time.Time,
) (biz.Evidence, error) {
	p, err := s.authorize(ctx, k, e, true)
	if errorx.IsReason(err, biz.ErrDenied.Reason()) {
		return biz.Evidence{Cause: biz.GapRevoked}, nil
	}
	if err != nil {
		return biz.Evidence{}, err
	}
	if !s.Gate.Deliver(k.Tenant) || !p.live(s.now()) || !s.now().Before(e.Expires) {
		return biz.Evidence{}, biz.ErrUnavailable
	}
	body, err := s.Envelope.Decrypt(ctx, aad(k.Tenant, e.Dispatch), msg.GetPayloadCipher())
	if err != nil {
		return biz.Evidence{}, biz.ErrUnavailable.WithCause(err)
	}
	if !p.live(s.now()) || !s.now().Before(e.Expires) || len(body) > biz.MaxPayload {
		clear(body)
		return biz.Evidence{}, biz.ErrUnavailable
	}
	return biz.Evidence{Expires: p.until, Origin: p.owner.Check, Delivery: biz.Delivery{
		MessageID: e.Action, Position: e.Position, Schema: msg.GetSchemaRevision(),
		EventTime: msg.GetEventTime().AsTime(), PublishTime: published,
		ContentType: msg.GetContentType(), Payload: body,
	}}, nil
}

func matches(k biz.Key, e biz.Entry, m *eventv1.SubscriptionMessage, publishedAt time.Time) bool {
	return m.GetSubscriptionId() == k.Subscription && m.GetTenantId() == k.Tenant && m.GetActionId() == e.Action &&
		m.GetDispatchId() == e.Dispatch && m.GetSubscriptionRevision() == e.Revision &&
		m.GetTenantEpoch() == e.Owner.Epochs.Tenant && !m.GetExpireTime().AsTime().Before(e.Expires) &&
		(e.Published.IsZero() || publishedAt.UTC().Truncate(time.Microsecond).Equal(e.Published))
}

type permission struct {
	owner biz.Permit
	until time.Time
}

func (p *permission) live(now time.Time) bool { return p.owner.Current() && now.Before(p.until) }

func (s *Store) authorize(ctx context.Context, k biz.Key, e biz.Entry, read bool) (permission, error) {
	var src origin
	if err := decode(e.SourceAuth, &src); err != nil {
		return permission{}, err
	}
	if !src.Epochs.Valid() || !e.Owner.Epochs.Valid() || e.Owner.Tenant != k.Tenant ||
		src.Epochs.Tenant != e.Owner.Epochs.Tenant || len(src.Permissions) == 0 {
		return permission{}, biz.ErrUnavailable
	}
	check := s.Actions.AuthorizeAction
	if read {
		check = s.Actions.AuthorizeRead
	}
	until, err := check(ctx, k.Tenant, e.Action)
	if err != nil {
		return permission{}, err
	}
	owner, err := s.Authority.Check(ctx, e.Owner, src.Permissions)
	if errorx.IsReason(err, biz.ErrDenied.Reason()) {
		if revokeErr := s.revokeOwner(ctx, k, e.Owner); revokeErr != nil {
			return permission{}, biz.ErrUnavailable.WithCause(revokeErr)
		}
	}
	if err != nil {
		return permission{}, err
	}
	if owner.Actor != e.Owner {
		return permission{}, biz.ErrDenied
	}
	if e.Expires.Before(until) {
		until = e.Expires
	}
	return permission{owner: owner, until: until}, nil
}

// 已明确失权的原启用人不能保留启用状态。仅改变原授权仍相同的订阅，避免影响刚重新授权的订阅。
func (s *Store) revokeOwner(ctx context.Context, k biz.Key, owner biz.Actor) error {
	k.Group = ""
	cmd := biz.Command{
		Query: biz.Query{Key: k, Method: "disable"}, Actor: biz.Actor{Tenant: k.Tenant},
		Reason: "SOURCE_REVOKED",
	}
	_, err := s.Commit(ctx, cmd, func(st *biz.Snapshot) (biz.Reply, error) {
		if !st.Sub.Enabled || st.Sub.Owner != owner {
			return biz.Reply{}, biz.ErrConflict
		}
		st.Sub.Enabled = false
		st.Sub.Revision++
		st.Sub.Updated = s.now()
		return biz.Reply{Sub: st.Sub}, nil
	})
	if errors.Is(err, biz.ErrConflict) || errors.Is(err, biz.ErrNotFound) {
		return nil
	}
	return err
}
