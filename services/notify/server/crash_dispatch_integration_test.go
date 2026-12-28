//go:build integration

package server

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// 在真实结算及业务出箱已执行、外层派发事务尚未提交时中止。
type crashSettlement struct {
	dispatch.Hooks
	attemptID string
}

func (s crashSettlement) Settle(ctx context.Context, u dispatch.Update) error {
	if err := s.Hooks.Settle(ctx, u); err != nil {
		return err
	}
	testutil.CrashPoint(crashLate, crashProof{AttemptID: s.attemptID, DispatchID: u.DispatchID, Result: dispatch.Result(u.State)})
	return nil
}

func crashDispatchChild(t *testing.T, c crashConfig, r *crashInstance) {
	switch c.Point {
	case crashReport, crashLate:
		out, err := r.Worker.Report(t.Context(), c.Report)
		requireOK(t, err)
		testutil.CrashPoint(crashReport, crashProof{AttemptID: c.Report.AttemptID, Result: out.Result})
	case crashLease, crashLost, crashQuery:
		claim, token := claimDispatch(t, r.delivery)
		if c.Point == crashLease {
			testutil.CrashPoint(crashLease, crashProof{Claim: claim})
		}
		_, proof := r.execute(t, c, claim, token, crashProof{})
		testutil.CrashPoint(c.Point, proof)
	default:
		t.Fatal("未定义派发断点")
	}
}

func (r *crashInstance) execute(t *testing.T, c crashConfig, claim dispatch.Claim, token dispatch.Token,
	original crashProof,
) (dispatch.Report, crashProof) {
	t.Helper()
	grant, err := r.Worker.Arm(t.Context(), claim)
	requireOK(t, err)
	token.AttemptID = grant.AttemptID
	m, err := r.Worker.Material(t.Context(), token)
	requireOK(t, err)
	requireOK(t, m.Check(r.clock.Now()))
	require.Equal(t, token.AttemptID, m.AttemptID)
	require.Empty(t, m.Endpoint.ReceiptKey)
	if original.AttemptID != "" {
		require.Equal(t, dispatch.Query, m.Operation)
		require.Equal(t, original.DispatchID, m.DispatchID)
		require.Equal(t, original.AttemptID, m.Lookup.AttemptID)
		require.Equal(t, original.Digest, m.Lookup.RequestDigest)
		require.Empty(t, m.Content.Text)
	} else {
		require.Equal(t, dispatch.Send, m.Operation)
		require.Equal(t, c.Point != crashLost, m.SignedReceipt)
	}
	observation, digest := crashWire(t, r.clock, c, m)
	report := dispatch.Report{Token: token, RequestID: uuid.NewString(), Operation: m.Operation, Observation: observation}
	requireOK(t, report.Check())
	return report, crashProof{DispatchID: m.DispatchID, AttemptID: m.AttemptID, Digest: digest, Result: observation.Result}
}

func crashDispatch(t *testing.T, c crashConfig, pg *testutil.Postgres) {
	target := startCrashTarget(t, &c, pg)
	seed := crashReplica(t, c, "notify-seed")
	// 只有渠道发布前的探测在本地直接结算，正式投递均走真实授权、报账和派发工作表。
	seed.system.SetQueue(seed.flow)
	req := seed.request(target.route(t, seed.flow))
	seed.system.SetQueue(seed.delivery.Queue)
	seed.accept(t, req)
	seed.drain(t, 1)
	seed.drain(t, 1)
	var original, proof crashProof
	if c.Point == crashReport || c.Point == crashLate {
		// 出口仍存活并持有原始报告，终止的是接收报告的 API 副本。
		claim, token := claimDispatch(t, seed.delivery)
		c.Report, original = seed.execute(t, c, claim, token, crashProof{})
	}
	testutil.CrashAt(t, "TestNotifyCrashChild", c.Point, c, &proof)
	if original.AttemptID != "" {
		require.Equal(t, original.AttemptID, proof.AttemptID)
		require.Equal(t, dispatch.Delivered, proof.Result)
		if c.Point == crashLate {
			require.Equal(t, original.DispatchID, proof.DispatchID)
		}
		proof = original
	}
	target.verify(t, proof, 0)
	r := crashReplica(t, c, "notify-after")
	report := c.Report
	queries := 0
	switch c.Point {
	case crashLease:
		report, proof = r.reclaim(t, c, target, proof)
	case crashReport:
		before := r.result(t, req)
		require.Equal(t, int32(1), before.GetCounts().GetDelivered())
		r.confirm(t, report)
		require.True(t, proto.Equal(before, r.result(t, req)))
	case crashLost, crashQuery, crashLate:
		r.recoverLost(t, proof, c.Point != crashLost)
		unknown := r.result(t, req)
		require.Equal(t, int32(1), unknown.GetCounts().GetUnknown())
		switch c.Point {
		case crashLost:
			require.Equal(t, dispatch.Accepted, proof.Result)
			r.clock.Advance(dispatch.ObservationAge)
			r.waitUnknown(t, proof, false)
			require.Equal(t, int32(1), r.result(t, req).GetCounts().GetUnknown())
		case crashQuery:
			require.Equal(t, dispatch.Unknown, proof.Result)
			r.clock.Advance(2 * time.Minute)
			target.clk.Advance(r.clock.Now().Sub(c.At))
			report = r.query(t, c, proof)
			queries = 1
		case crashLate:
			r.confirm(t, report)
		}
		if c.Point != crashLost {
			require.Greater(t, r.result(t, req).GetRevision(), unknown.GetRevision())
		}
	}
	if c.Point != crashLost {
		r.checkReportReplay(t, req, report)
	}
	r.closed(t, req, proof, queries, c.Point == crashLost)
	target.verify(t, proof, queries)
}

func (r *crashInstance) reclaim(t *testing.T, c crashConfig, target *crashTarget, old crashProof) (dispatch.Report, crashProof) {
	t.Helper()
	var dispatchID string
	r.transaction(t, c.Tenant, func(tx *gorm.DB) error {
		return tx.Raw(`SELECT dispatch_id FROM notify_dispatch_work WHERE tenant_id=? AND id=? AND generation=?
            AND state='LEASED' AND attempt_id IS NULL`, c.Tenant, old.Claim.JobID, old.Claim.Generation).Row().Scan(&dispatchID)
	})
	require.Empty(t, r.attempts(t, dispatchID))
	r.clock.Advance(dispatch.WorkLease + time.Second)
	target.clk.Advance(r.clock.Now().Sub(c.At))
	claim, token := claimDispatch(t, r.delivery)
	require.Equal(t, old.Claim.JobID, claim.JobID)
	require.Equal(t, old.Claim.Generation+1, claim.Generation)
	grant, err := r.Worker.Arm(t.Context(), old.Claim)
	require.Equal(t, errorx.CodeFailedPrecondition, errorx.CodeOf(err))
	require.Empty(t, grant.AttemptID)
	require.Empty(t, r.attempts(t, dispatchID))
	target.verify(t, old, 0)
	report, proof := r.execute(t, c, claim, token, crashProof{})
	require.Equal(t, dispatchID, proof.DispatchID)
	r.confirm(t, report)
	return report, proof
}

func (r *crashInstance) attempts(t *testing.T, id string) []dispatch.Attempt {
	t.Helper()
	attempts, err := r.delivery.Queue.Attempts(t.Context(), r.tenant.String(), id)
	requireOK(t, err)
	return attempts
}

func (r *crashInstance) recoverLost(t *testing.T, proof crashProof, queryable bool) {
	t.Helper()
	attempts := r.attempts(t, proof.DispatchID)
	require.Len(t, attempts, 1)
	require.Equal(t, proof.AttemptID, attempts[0].ID)
	require.Equal(t, "SENDING", attempts[0].Result)
	require.Equal(t, dispatch.Send, attempts[0].Operation)
	var receipts int
	r.transaction(t, r.tenant, func(tx *gorm.DB) error {
		return tx.Raw(`SELECT count(*) FROM notify_receipt WHERE tenant_id=?`, r.tenant).Row().Scan(&receipts)
	})
	require.Zero(t, receipts)
	r.clock.Advance(dispatch.WorkLease + time.Second)
	r.waitUnknown(t, proof, true)
	// 在推进时钟前检查整个等待窗口内的计划，避免跳过不应出现的外部 QUERY 或自动 SEND。
	var open, expected int
	r.transaction(t, r.tenant, func(tx *gorm.DB) error {
		return tx.Raw(`SELECT count(*), count(*) FILTER (WHERE w.operation='QUERY' AND w.state='PENDING'
			AND d.can_query=? AND w.local_only=? AND w.deadline=d.reconcile_until
			AND (w.due_at=d.reconcile_until)=w.local_only)
			FROM notify_dispatch_work w JOIN notify_dispatch d ON d.tenant_id=w.tenant_id AND d.id=w.dispatch_id
			WHERE w.tenant_id=? AND w.dispatch_id=? AND w.state<>'CLOSED'`,
			queryable, !queryable, r.tenant, proof.DispatchID).Row().Scan(&open, &expected)
	})
	require.Equal(t, 1, open)
	require.Equal(t, 1, expected)
	err := r.delivery.Queue.Retry(t.Context(), r.tenant.String(), proof.DispatchID, uuid.NewString())
	require.Equal(t, errorx.CodeFailedPrecondition, errorx.CodeOf(err))
}

func (r *crashInstance) runUntil(t *testing.T, done func(context.Context) bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	var g errgroup.Group
	g.Go(func() error { return r.Worker.Run(ctx) })
	defer func() { cancel(); requireOK(t, g.Wait()) }()
	require.Eventually(t, func() bool { return done(ctx) }, 10*time.Second, 10*time.Millisecond)
}

func (r *crashInstance) waitUnknown(t *testing.T, proof crashProof, pending bool) {
	t.Helper()
	r.runUntil(t, func(ctx context.Context) bool {
		u, err := r.delivery.Queue.Lookup(ctx, r.tenant.String(), proof.DispatchID)
		return err == nil && u.State == "UNKNOWN" && u.Reason == "LOST" && !u.Retryable && u.ReceiptPending == pending
	})
	offer, err := r.Worker.Offer(t.Context())
	requireOK(t, err)
	require.Empty(t, offer.JobID)
	attempts := r.attempts(t, proof.DispatchID)
	require.Len(t, attempts, 1)
	require.Equal(t, "UNKNOWN", attempts[0].Result)
}

func (r *crashInstance) query(t *testing.T, c crashConfig, original crashProof) dispatch.Report {
	t.Helper()
	var offer dispatch.Offer
	r.runUntil(t, func(ctx context.Context) bool {
		var err error
		offer, err = r.Worker.Offer(ctx)
		return err == nil && offer.JobID != ""
	})
	require.Equal(t, dispatch.Query, offer.Operation)
	token := dispatch.Token{TenantID: offer.TenantID, Proof: dispatchTestKey()}
	digest := sha256.Sum256(token.Proof)
	claim := dispatch.Claim{Lease: offer.Lease, RequestID: uuid.NewString(), ProofHash: digest[:]}
	report, proof := r.execute(t, c, claim, token, original)
	require.NotEqual(t, original.AttemptID, proof.AttemptID)
	r.confirm(t, report)
	return report
}

func (r *crashInstance) confirm(t *testing.T, report dispatch.Report) {
	t.Helper()
	out, err := r.Worker.Report(t.Context(), report)
	requireOK(t, err)
	require.Equal(t, dispatch.Outcome{Result: dispatch.Delivered}, out)
}

func (r *crashInstance) checkReportReplay(t *testing.T, req *eventv1.NotificationRequested, report dispatch.Report) {
	t.Helper()
	before := r.result(t, req)
	require.Equal(t, int32(1), before.GetCounts().GetDelivered())
	r.confirm(t, report)
	require.True(t, proto.Equal(before, r.result(t, req)))
	// 使用原始执行槽证明和一条语法合法、与已送达矛盾的过期观测，不得覆盖已结算的业务修订。
	r.clock.Advance(dispatch.ObservationAge + time.Second)
	report.RequestID = uuid.NewString()
	report.ObservedAt = r.clock.Now()
	report.Result = dispatch.Rejected
	report.Evidence = dispatch.Evidence{Reason: "TEMPORARY", TargetKey: report.Evidence.TargetKey}
	requireOK(t, report.Check())
	require.True(t, report.Binds(dispatch.Webhook, dispatch.QueryKey{}))
	_, err := r.Worker.Report(t.Context(), report)
	require.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
	require.True(t, proto.Equal(before, r.result(t, req)))
}

func (r *crashInstance) closed(t *testing.T, req *eventv1.NotificationRequested, proof crashProof, queries int, lost bool) {
	t.Helper()
	attempts := r.attempts(t, proof.DispatchID)
	require.Len(t, attempts, 1+queries)
	require.Equal(t, dispatch.Send, attempts[0].Operation)
	require.Equal(t, proof.AttemptID, attempts[0].ID)
	if queries == 1 {
		require.Equal(t, dispatch.Query, attempts[1].Operation)
		require.Equal(t, "UNKNOWN", attempts[0].Result)
	}
	wantReceipts := 1
	state := "DELIVERED"
	if lost {
		wantReceipts = 0
		state = "UNKNOWN"
	} else {
		require.Equal(t, "WEBHOOK_COMMITTED", attempts[queries].EvidenceKind)
	}
	require.Equal(t, state, attempts[queries].Result)
	u, err := r.delivery.Queue.Lookup(t.Context(), r.tenant.String(), proof.DispatchID)
	requireOK(t, err)
	require.Equal(t, state, u.State)
	require.False(t, u.ReceiptPending || u.Retryable || u.Disputed)
	var sends, reads, receipts, work, slots, material, deliveries int
	var versions int64
	r.transaction(t, r.tenant, func(tx *gorm.DB) error {
		return tx.Raw(`SELECT attempt_count,query_count,
            (SELECT count(*) FROM notify_receipt WHERE tenant_id=? AND attempt_id=? AND source_attempt_id=?
                AND NOT is_disputed AND evidence_kind='WEBHOOK_COMMITTED'),
            (SELECT count(*) FROM notify_dispatch_work WHERE tenant_id=? AND state<>'CLOSED'),
            (SELECT count(*) FROM notify_slot WHERE tenant_id=?),
            (SELECT count(*) FROM notify_attempt WHERE tenant_id=? AND (provider_ref_cipher IS NOT NULL OR material_cipher IS NOT NULL)),
            (SELECT count(*) FROM notification_delivery WHERE tenant_id=?),
            (SELECT count(*) FROM mq_outbox WHERE tenant_id=? AND ce_type='iot.notify.delivery.changed.v1')
            FROM notify_dispatch WHERE tenant_id=? AND id=? AND body_cipher IS NULL`,
			r.tenant, proof.AttemptID, attempts[queries].ID, r.tenant, r.tenant, r.tenant, r.tenant, r.tenant,
			r.tenant, proof.DispatchID).Row().
			Scan(&sends, &reads, &receipts, &work, &slots, &material, &deliveries, &versions)
	})
	require.Equal(t, []int{1, queries, wantReceipts, 0, 0, 0, 1}, []int{sends, reads, receipts, work, slots, material, deliveries})
	require.Equal(t, r.result(t, req).GetRevision(), versions)
	t.Logf("副本接管派发 %s，状态 %s，发送 %d，查询 %d，回证 %d，业务修订 %d",
		proof.DispatchID, state, sends, reads, receipts, versions)
}

func (s *crashTarget) route(t *testing.T, f *flow) *v1.NotificationRoute {
	t.Helper()
	editor := user(t.Context(), f.tenant, f.owner)
	review := user(t.Context(), f.tenant, f.reviewer)
	ep := &v1.WebhookEndpoint{Url: "https://notify.example.test/receive", SigningKey: s.signing}
	if len(s.receipt) != 0 {
		ep.QueryUrl, ep.ReceiptKey = "https://notify.example.test/query", s.receipt
	}
	ch, err := f.CreateChannel(editor, &v1.CreateChannelRequest{RequestId: uuid.NewString(), Channel: &v1.Channel{
		DisplayName: "签收回证", ChannelType: v1.ChannelType_CHANNEL_TYPE_WEBHOOK, RequireReceipt: len(s.receipt) != 0,
		Endpoint: &v1.DispatchEndpoint{Protocol: &v1.DispatchEndpoint_Webhook{Webhook: ep}},
	}})
	requireOK(t, err)
	ch, err = f.SubmitChannel(editor, &v1.SubmitChannelRequest{Name: ch.GetName(), Etag: ch.GetEtag()})
	requireOK(t, err)
	probe, err := f.TestChannel(editor, &v1.TestChannelRequest{
		Name: ch.GetName(), Etag: ch.GetEtag(), RequestId: uuid.NewString(),
	})
	requireOK(t, err)
	require.Equal(t, "CONNECTED", probe.GetResult())
	ch, err = f.PublishChannel(review, &v1.PublishChannelRequest{
		Name: ch.GetName(), Etag: ch.GetEtag(), CandidateDigest: ch.GetCandidateDigest(),
	})
	requireOK(t, err)
	require.Equal(t, len(s.receipt) != 0, ch.GetDeliveryCapable())
	tpl, err := f.CreateTemplate(editor, &v1.CreateTemplateRequest{Template: &v1.Template{
		DisplayName: "签收模板", Category: alarmCategory, DefaultLocale: "zh-CN",
		Variables: []*v1.Variable{
			{Key: "count", Type: v1.VariableType_VARIABLE_TYPE_INTEGER, Required: true, Minimum: 1, Maximum: 1000},
			{Key: "severity", Type: v1.VariableType_VARIABLE_TYPE_INTEGER, Required: true, Minimum: 1, Maximum: 5},
		},
		Localizations: []*v1.Localization{{Locale: "zh-CN", Webhook: &v1.TextVariant{
			Title: "等级告警", Body: "共 {{count}} 条提醒", Summary: "共 {{member_count}} 条通知",
		}}},
	}})
	requireOK(t, err)
	tpl, err = f.SubmitTemplate(editor, &v1.SubmitTemplateRequest{Name: tpl.GetName(), Etag: tpl.GetEtag()})
	requireOK(t, err)
	tpl, err = f.PublishTemplate(review, &v1.PublishTemplateRequest{
		Name: tpl.GetName(), Etag: tpl.GetEtag(), CandidateDigest: tpl.GetCandidateDigest(),
	})
	requireOK(t, err)
	route := &v1.NotificationRoute{
		DisplayName: "外部签收", Category: alarmCategory, DefaultLocale: "zh-CN",
		Sources: []eventv1.NotificationSource{alarmSource},
		Bindings: []*v1.Binding{{
			Channel: ch.GetName(), ChannelRevision: ch.GetRevision(),
			Template: tpl.GetName(), TemplateRevision: tpl.GetRevision(),
			Selectors: []*v1.Selector{{Target: &v1.Selector_Endpoint{Endpoint: true}}},
		}},
	}
	r, err := f.CreateNotificationRoute(editor, &v1.CreateNotificationRouteRequest{NotificationRoute: route})
	requireOK(t, err)
	r, err = f.SubmitNotificationRoute(editor, &v1.SubmitNotificationRouteRequest{Name: r.GetName(), Etag: r.GetEtag()})
	requireOK(t, err)
	r, err = f.PublishNotificationRoute(review, &v1.PublishNotificationRouteRequest{
		Name: r.GetName(), Etag: r.GetEtag(), CandidateDigest: r.GetCandidateDigest(),
	})
	requireOK(t, err)
	require.Equal(t, len(s.receipt) != 0, r.GetDeliveryCapable())
	return r
}
