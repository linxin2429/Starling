//go:build integration

package server

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/notifyclient"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/data"
	"github.com/linxin2429/Starling/services/notify/internal/observe"
)

func (f *flow) withController(t *testing.T, repo biz.Repository, auth biz.Authority) *biz.System {
	t.Helper()
	gate, err := (rollout.Config{Internal: f.tenant.String(), External: f.tenant.String()}).Compile("test")
	requireOK(t, err)
	key, err := f.store.LoadPrivacyKey(t.Context(), f.activationKey, "")
	requireOK(t, err)
	engine := biz.New(repo, auth, f.clock, idgen.V7{}, key, f, (*observe.Metrics)(nil), 1, gate)
	engine.SetQueue(f)
	return engine
}

type observedIntake struct {
	Issues, Bound, Results, Messages, Slots int
}

func (f *flow) observed(t *testing.T) observedIntake {
	t.Helper()
	var out observedIntake
	f.transaction(t, f.tenant, func(tx *gorm.DB) error {
		return tx.Raw(`SELECT
 (SELECT count(*) FROM notify_issue WHERE tenant_id=?) AS issues,
 (SELECT count(*) FROM notification_identity WHERE tenant_id=?) AS bound,
 (SELECT count(*) FROM mq_outbox WHERE tenant_id=? AND ce_type='iot.notify.delivery.changed.v1') AS results,
 (SELECT count(*) FROM inbox_message WHERE tenant_id=?) AS messages,
 (SELECT coalesce(sum(used),0) FROM notify_inbox_budget WHERE tenant_id=?) AS slots`,
			f.tenant, f.tenant, f.tenant, f.tenant, f.tenant).Scan(&out).Error
	})
	return out
}

func ruleIntentFlow(t *testing.T, f *flow) {
	route := f.route(t, f.channel(t), f.templateFor(t, v1.Category_CATEGORY_RULE))
	// 与 rule.freezeNotification 相同，动作、业务键、outbox 和 CE 都使用动作 ID。
	in := f.request(route)
	in.Source = eventv1.NotificationSource_NOTIFICATION_SOURCE_RULE
	in.Mid, in.BusinessKey = in.GetActionId(), in.GetActionId()
	digest, err := notifyclient.Digest(in)
	requireOK(t, err)
	f.trustedDigest = digest[:]
	forged := proto.CloneOf(in)
	forged.Mid = idgen.NewString()
	forged.Variables = variables(2, 2)
	f.accept(t, forged)
	f.drain(t, 1)
	require.Equal(t, observedIntake{Issues: 1}, f.observed(t))
	for range 2 {
		f.consume(t, in, 1)
	}
	f.drain(t, 1)
	f.drain(t, 1)
	f.accept(t, in)
	f.drain(t, 0)
	require.Equal(t, observedIntake{Issues: 1, Bound: 1, Results: 2, Messages: 1, Slots: 2}, f.observed(t))
	req := &v1.GetNotificationResultRequest{TenantId: in.GetTenantId(), NotificationId: in.
		GetNotificationId(), ActionId: in.GetActionId()}
	result, err := f.GetNotificationResult(internal(t.Context(), "rule"), req)
	requireOK(t, err)
	require.Equal(t, int64(2), result.GetRevision())
	require.Equal(t, int32(1), result.GetCounts().GetDelivered())
	require.Equal(t, in.GetActionId(), result.GetBusinessKey())
	_, err = f.GetNotificationResult(internal(t.Context(), "alarm"), req)
	require.ErrorIs(t, err, biz.ErrMissingResult)
	f.verifyOutbox(t, result)
	revoked := proto.CloneOf(in)
	revoked.ActionId, revoked.NotificationId = idgen.NewString(), idgen.NewString()
	revoked.Mid, revoked.BusinessKey = revoked.GetActionId(), revoked.GetActionId()
	digest, err = notifyclient.Digest(revoked)
	requireOK(t, err)
	f.revoked, f.trustedDigest = true, digest[:]
	f.accept(t, revoked)
	f.drain(t, 1)
	req.ActionId, req.NotificationId = revoked.GetActionId(), revoked.GetNotificationId()
	result, err = f.GetNotificationResult(internal(t.Context(), "rule"), req)
	requireOK(t, err)
	require.Equal(t, "SOURCE_REVOKED", result.GetReason())
	require.Equal(t, observedIntake{Issues: 1, Bound: 2, Results: 3, Messages: 1, Slots: 2}, f.observed(t))
}

func (f *flow) verifyOutbox(t *testing.T, result *v1.DeliveryChanged) {
	t.Helper()
	var rows []struct{ Payload []byte }
	f.transaction(t, f.tenant, func(tx *gorm.DB) error {
		return tx.
			Raw(`SELECT payload FROM mq_outbox WHERE tenant_id=? AND ce_type='iot.notify.delivery.changed.v1'
 ORDER BY id LIMIT 3`, f.tenant).Scan(&rows).Error
	})
	require.Len(t, rows, 2)
	var envelope eventv1.DomainEvent
	require.NoError(t, proto.Unmarshal(rows[1].Payload, &envelope))
	require.Equal(t, result.GetNotificationId(), envelope.GetAggregateId())
	require.Equal(t, result.GetRevision(), envelope.GetAggregateVersion())
	var got v1.DeliveryChanged
	require.NoError(t, envelope.GetPayload().UnmarshalTo(&got))
	require.True(t, proto.Equal(result, &got))
}

func securityFlow(t *testing.T, f *flow) {
	ctx := user(t.Context(), f.tenant, f.owner)
	route := f.route(t, f.channel(t), f.templateFor(t, v1.Category_CATEGORY_SECURITY))
	issued, revoked, expired, disabled, missing := f.request(route), f.request(route),
		f.request(route), f.request(route), f.request(route)
	f.accept(t, issued)
	f.drain(t, 1)
	f.drain(t, 1)
	f.revoked = true
	f.accept(t, revoked)
	f.drain(t, 1)
	f.revoked = false
	expired.OccurredAt = timestamppb.New(f.clock.Now().Add(-time.Hour))
	expired.ExpiresAt = timestamppb.New(f.clock.Now())
	f.accept(t, expired)
	f.drain(t, 1)
	f.accept(t, disabled)
	_, err := f.DisableNotificationRoute(ctx, &v1.DisableNotificationRouteRequest{Name: route.
		GetName(), Etag: route.GetEtag()})
	requireOK(t, err)
	f.drain(t, 1)
	missing.RouteId = idgen.NewString()
	f.accept(t, missing)
	f.drain(t, 1)
	require.Equal(t, "SOURCE_REVOKED", f.result(t, revoked).GetReason())
	require.Equal(t, "EXPIRED", f.result(t, expired).GetReason())
	require.Equal(t, "ROUTE_DISABLED", f.result(t, disabled).GetReason())
	require.Equal(t, "NO_ROUTE", f.result(t, missing).GetReason())
	all := []*eventv1.NotificationRequested{issued, revoked, expired, disabled, missing}
	for _, allow := range []bool{true, false} {
		limit := 4
		if !allow {
			f.deny = "alarm:security:read"
			limit = 0
		}
		page, err := f.ListNotifications(ctx, &v1.ListNotificationsRequest{})
		requireOK(t, err)
		require.Len(t, page.GetNotifications(), limit)
		for _, in := range all {
			key := "notifications/" + in.GetNotificationId()
			_, err := f.GetNotification(ctx, &v1.GetNotificationRequest{Name: key})
			if allow && in != missing {
				requireOK(t, err)
				continue
			}
			require.ErrorIs(t, err, biz.ErrNotFound)
			_, err = f.ListDeliveries(ctx, &v1.ListDeliveriesRequest{Parent: key})
			require.ErrorIs(t, err, biz.ErrNotFound)
			_, err = f.ListAttempts(ctx,
				&v1.ListAttemptsRequest{Parent: key + "/deliveries/" + idgen.NewString()})
			require.ErrorIs(t, err, biz.ErrNotFound)
		}
	}
}

// 从真实数据库预算行锁、入箱和结果写入后不同位置模拟授权失效。
type delayedStore struct {
	*data.Store
	f       *flow
	step    string
	revoked bool
}

func (d *delayedStore) Valid() bool       { return !d.revoked }
func (d *delayedStore) CanDispatch() bool { return d.Valid() }

func (d *delayedStore) pause(step string) {
	if step == d.step {
		d.f.clock.Advance(1100 * time.Millisecond)
	}
	if step == "insert" && d.step == "invalidate" {
		d.revoked = true
	}
}

func (d *delayedStore) InboxSlot(ctx context.Context, t, user uuid.UUID, at time.Time) (time.Time, error) {
	next, err := d.Store.InboxSlot(ctx, t, user, at)
	d.pause("slot")
	return next, err
}

func (d *delayedStore) InsertInbox(ctx context.Context, t uuid.UUID, m *biz.InboxMessage) error {
	err := d.Store.InsertInbox(ctx, t, m)
	d.pause("insert")
	return err
}

func (d *delayedStore) Publish(ctx context.Context, t uuid.UUID, n *biz.Notification) error {
	err := d.Store.Publish(ctx, t, n)
	d.pause("publish")
	return err
}

type trackedGrants struct {
	*flow
	lease *delayedStore
}

func (a trackedGrants) Check(ctx context.Context, t uuid.UUID, g []biz.Grant) ([]biz.Grant, error) {
	biz.TrackGrant(ctx, a.lease)
	return a.flow.Check(ctx, t, g)
}

func inboxDeadlineFlow(t *testing.T, f *flow) {
	route := f.route(t, f.channel(t), f.template(t))
	in := f.request(route)
	f.accept(t, in)
	d := &delayedStore{Store: f.store, f: f}
	engine := f.withController(t, d, trackedGrants{f, d})
	fail := func(step string, want observedIntake) {
		d.step = step
		work, err := engine.Claim(t.Context(), 1)
		requireOK(t, err)
		require.Len(t, work, 1)
		err = engine.Process(t.Context(), work[0])
		require.ErrorIs(t, err, biz.ErrUnavailable)
		require.Equal(t, want, f.observed(t))
		require.Empty(t, f.hints)
		d.revoked = false
		f.clock.Advance(61 * time.Second)
	}
	fail("publish", observedIntake{})
	f.drain(t, 1)
	for _, step := range []string{"slot", "insert", "invalidate", "publish"} {
		fail(step, observedIntake{Bound: 1, Results: 1})
		require.Equal(t, int32(1), f.result(t, in).GetCounts().GetPending())
	}
	f.drain(t, 1)
	require.Equal(t, observedIntake{Bound: 1, Results: 2, Messages: 1, Slots: 2}, f.observed(t))
	require.Len(t, f.hints, 1)
}

func bulkRecipientsFlow(t *testing.T, f *flow) {
	ctx := user(t.Context(), f.tenant, f.owner)
	route := f.routeTo(t, f.channel(t), f.template(t), byUser(f.owner), byUser(f.reviewer))
	in := f.request(route)
	f.accept(t, in)
	f.drain(t, 1)
	f.drain(t, 2)
	require.Equal(t, int32(2), f.result(t, in).GetCounts().GetDelivered())
	require.Len(t, f.hints, 2)
	f.smtp(t)
	pref := f.verifyOwner(t)
	proof, err := f.store.Proof(ctx, biz.Actor{TenantID: f.tenant, UserID: f.owner}, "EMAIL")
	requireOK(t, err)
	lookups := []biz.RecipientLookup{
		{UserID: f.owner, Field: "EMAIL", Kind: "email", AddressHash: proof.AddressHash},
		{UserID: f.reviewer, Field: "PHONE", Kind: "voice", AddressHash: proof.AddressHash},
	}
	for _, enabled := range []bool{true, false} {
		pref, err = f.subscribe(ctx, pref, enabled)
		requireOK(t, err)
		rows, err := f.store.RecipientsForPlan(ctx, f.tenant, lookups)
		requireOK(t, err)
		require.Len(t, rows, 2)
		require.Equal(t, proof.ID, rows[0].Proof.ID)
		require.Equal(t, f.owner, rows[0].Preference.UserID)
		require.Equal(t, !enabled, rows[0].Denied)
		require.Nil(t, rows[1].Proof)
		require.False(t, rows[1].Denied)
		require.Equal(t, f.reviewer, rows[1].Preference.UserID)
	}
}

// 首轮班表保存值班人员及发生时刻，跨月换班后只能给原人员与仍在岗人员的交集投递。
func onCallFlow(t *testing.T, f *flow) {
	groupID, next := idgen.New(), idgen.New()
	sel := &v1.Selector{Target: &v1.Selector_OnCallGroupId{OnCallGroupId: groupID.String()}}
	r := f.routeTo(t, f.channel(t), f.template(t), sel)
	in := f.request(r)
	id := uuid.MustParse(in.GetNotificationId())
	f.accept(t, in)
	f.drain(t, 1)
	f.clock.Advance(10 * time.Second)
	f.users = []uuid.UUID{f.reviewer, next}
	f.drain(t, 2)
	n, err := f.store.Notification(t.Context(), f.tenant, id, false)
	requireOK(t, err)
	require.Equal(t, int32(1), n.Counts.Delivered)
	require.Equal(t, int32(1), n.Counts.Suppressed)
	duty := n.Duties[groupID]
	require.Equal(t, int64(1), duty.Revision)
	require.True(t, duty.At.Equal(in.GetOccurredAt().AsTime()))
	require.ElementsMatch(t, []uuid.UUID{f.owner, f.reviewer}, duty.UserIDs)
	for _, userID := range []uuid.UUID{f.owner, f.reviewer, next} {
		ctx := user(t.Context(), f.tenant, userID)
		rows, err := f.ListInboxMessages(ctx, &v1.ListInboxMessagesRequest{})
		requireOK(t, err)
		require.Equal(t, userID == f.reviewer, len(rows.GetInboxMessages()) == 1)
	}
}
