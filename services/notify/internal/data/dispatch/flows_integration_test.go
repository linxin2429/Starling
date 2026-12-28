//go:build integration

package dispatch

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/pkg/errorx"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
	"github.com/linxin2429/Starling/services/notify/internal/data/adapter"
)

func (f *fixture) noWork(t *testing.T) {
	t.Helper()
	require.NoError(t, f.poll(t.Context()))
	o, err := f.Offer(t.Context())
	require.NoError(t, err)
	require.Empty(t, o.JobID)
}

func (f *fixture) armDenied(t *testing.T) {
	t.Helper()
	c, _ := request(f.take(t))
	g, err := f.Arm(t.Context(), c)
	require.Error(t, err)
	require.Empty(t, g)
}

func (f *fixture) attemptList(t *testing.T) []biz.Attempt {
	t.Helper()
	out, err := f.Attempts(t.Context(), f.job.TenantID, f.job.DispatchID)
	require.NoError(t, err)
	return out
}

func (f *fixture) smtp() {
	f.job.Channel = biz.SMTP
	f.job.Endpoint = biz.Endpoint{
		Host: "mail.example.org", Sender: "sender@example.org", Username: "sender", Password: uuid.NewV4().String(),
	}
	f.job.Content = biz.Content{Text: "固定测试邮件", Destination: "inbox@example.org", Title: "测试"}
}

func (f *fixture) signed() {
	f.job.Channel = biz.Webhook
	f.job.Endpoint = biz.Endpoint{
		URL: "https://hook.example.org/send", QueryURL: "https://hook.example.org/query",
		SigningKey: secretBytes(), ReceiptKey: secretBytes(),
	}
	f.job.Content = biz.Content{Category: "ALARM", Event: "RAISE", Text: "固定测试", Count: 1, OccurredAt: f.now()}
}

func testSingleUse(t *testing.T, f *fixture) {
	ctx := t.Context()
	f.push(t)
	o := f.take(t)
	type result struct {
		claim biz.Claim
		token biz.Token
		grant biz.Grant
		err   error
	}
	competition := make(chan result, 2)
	for range 2 {
		go func() {
			c, token := request(o)
			g, err := f.Arm(ctx, c)
			token.AttemptID = g.AttemptID
			competition <- result{c, token, g, err}
		}()
	}
	winner, loser := <-competition, <-competition
	if winner.err != nil {
		winner, loser = loser, winner
	}
	require.NoError(t, winner.err)
	require.Error(t, loser.err)
	grant, err := f.Arm(ctx, winner.claim)
	require.NoError(t, err)
	require.Equal(t, winner.grant, grant)
	loser.claim.RequestID = winner.claim.RequestID
	_, err = f.Arm(ctx, loser.claim)
	require.Error(t, err)
	loser.token.AttemptID = winner.grant.AttemptID
	_, err = f.Material(ctx, loser.token)
	require.Error(t, err)
	require.Len(t, f.attemptList(t), 1)
	f.auth.credentialErr = deny()
	_, err = f.Material(ctx, winner.token)
	require.Error(t, err)
	f.auth.credentialErr = nil
	m, err := f.Material(ctx, winner.token)
	require.NoError(t, err)
	_, err = f.Material(ctx, winner.token)
	require.Error(t, err)
	r := f.observation(winner.token, m, biz.Accepted, biz.Evidence{Kind: "SMS_ACCEPTED", ProviderRef: "fixed"})
	f.auth.settleErr = conflict()
	_, err = f.Report(ctx, r)
	require.Error(t, err)
	require.Empty(t, f.current(t).State)
	f.auth.settleErr = nil
	_, err = f.Report(ctx, r)
	require.NoError(t, err)
	bad := f.observation(winner.token, m, biz.Rejected, biz.Evidence{Reason: "TEMPORARY"})
	out, err := f.Report(ctx, bad)
	require.NoError(t, err)
	require.True(t, out.Disputed)
	require.Equal(t, "ACCEPTED", f.current(t).State)
	require.False(t, f.current(t).ReceiptPending)
	f.clock.Advance(time.Hour)
	f.noWork(t)
}

func testPermissions(t *testing.T, f *fixture) {
	ctx := t.Context()
	f.push(t)
	other := f.id()
	_, err := f.Lookup(db.WithTenant(ctx, other), f.job.TenantID, f.job.DispatchID)
	require.Error(t, err)
	_, err = f.Lookup(ctx, other, f.job.DispatchID)
	require.Error(t, err)
	wrong := f.job
	wrong.Content.SMSUnits++
	require.Error(t, f.Enqueue(ctx, wrong))
	err = f.platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		var body []byte
		return f.platform.Conn(ctx).Raw(`SELECT body_cipher FROM notify_dispatch LIMIT 1`).Scan(&body).Error
	}, db.ReadOnly())
	require.Error(t, err)
	require.Equal(t, "42501", db.SQLState(err))
	c, _ := request(f.take(t))
	f.clock.Advance(31 * time.Second)
	_, err = f.Arm(ctx, c)
	require.Error(t, err)
	f.auth.authErr = errors.New("依赖不可用")
	f.armDenied(t)
	f.auth.authErr = nil
	f.noWork(t)
	f.clock.Advance(time.Second)
	f.auth.permit.DeferUntil = f.now().Add(time.Minute)
	f.armDenied(t)
	f.auth.permit.DeferUntil = time.Time{}
	f.noWork(t)
	f.clock.Advance(time.Minute)
	f.auth.permit.Endpoint.AccountID = "changed"
	f.armDenied(t)
	require.Equal(t, "SUPPRESSED", f.current(t).State)
	require.Empty(t, f.attemptList(t))
}

func testMemberRejections(t *testing.T, f *fixture) {
	ctx := t.Context()
	f.job.MemberCount = 2
	f.push(t)
	token, m := f.issueMaterial(t)
	report := f.observation(token, m, biz.Rejected, biz.Evidence{Reason: "TEMPORARY"})
	_, err := f.Report(ctx, report)
	require.NoError(t, err)
	f.clock.Advance(10 * time.Second)
	c, _ := request(f.take(t))
	revoked, other := f.id(), f.id()
	f.auth.permit.Allowed = false
	f.auth.permit.Rejections = map[string]string{revoked: "SOURCE_REVOKED", other: "GROUP_INVALIDATED"}
	// 模拟业务层发现名单已改变。派发封口和逐人结算必须同时回滚，仍可按原代次重核。
	f.auth.settleErr = conflict()
	_, err = f.Arm(ctx, c)
	require.Error(t, err)
	require.Empty(t, f.current(t).State)
	before := len(f.auth.updates)
	f.auth.settleErr = nil
	g, err := f.Arm(ctx, c)
	require.Error(t, err)
	require.Empty(t, g)
	require.Len(t, f.auth.updates, before+1)
	u := f.auth.updates[before]
	require.Equal(t, f.auth.permit.Rejections, u.Rejections)
	require.Equal(t, "GROUP_INVALIDATED", u.Reason)
	require.Equal(t, "SUPPRESSED", u.State)
	require.False(t, u.Retryable)
	u.Rejections = nil
	require.True(t, u.Equal(f.current(t)))
	require.Len(t, f.attemptList(t), 1)
	require.Error(t, f.Retry(ctx, f.job.TenantID, f.job.DispatchID, uuid.NewV4().String()))
	f.auth.permit.Allowed, f.auth.permit.Rejections = true, nil
	_, err = f.Arm(ctx, c)
	require.Error(t, err)
	f.clock.Advance(time.Minute)
	f.noWork(t)
	require.Len(t, f.auth.updates, before+1)
}

func testDisputedEvidence(t *testing.T, f *fixture) {
	ctx := t.Context()
	f.push(t)
	token, m := f.issueMaterial(t)
	accepted := f.observation(token, m, biz.Accepted, biz.Evidence{Kind: "SMS_ACCEPTED", ProviderRef: "physical"})
	_, err := f.Report(ctx, accepted)
	require.NoError(t, err)
	f.clock.Advance(34 * time.Second)
	token, m = f.issueMaterial(t)
	receipt := f.observation(token, m, biz.Delivered, biz.Evidence{Kind: "SMS_REPORT", ProviderRef: "physical"})
	_, err = f.Report(ctx, receipt)
	require.NoError(t, err)
	delivered := f.current(t)
	require.False(t, delivered.Disputed)
	require.Equal(t, "DELIVERED", delivered.State)
	require.Equal(t, "SMS_REPORT", f.attemptList(t)[1].EvidenceKind)
	before := len(f.auth.updates)
	contradiction := receipt
	contradiction.RequestID, contradiction.Result = uuid.NewV4().String(), biz.Failed
	f.clock.Advance(time.Second)
	f.auth.settleErr = conflict()
	_, err = f.Report(ctx, contradiction)
	require.Error(t, err)
	require.True(t, delivered.Equal(f.current(t)))
	require.Equal(t, "SMS_REPORT", f.attemptList(t)[1].EvidenceKind)
	f.auth.settleErr = nil
	for range 2 {
		out, err := f.Report(ctx, contradiction)
		require.NoError(t, err)
		require.True(t, out.Disputed)
		require.Equal(t, biz.Delivered, out.Result)
		f.clock.Advance(time.Second)
	}
	require.Len(t, f.auth.updates, before+1)
	delivered.Disputed, delivered.Reason = true, "DISPUTED"
	require.True(t, delivered.Equal(f.current(t)))
	require.True(t, delivered.Equal(f.auth.updates[before]))
	attempts := f.attemptList(t)
	require.Len(t, attempts, 2)
	require.Equal(t, "SMS_ACCEPTED", attempts[0].EvidenceKind)
	require.Equal(t, "DISPUTED", attempts[1].EvidenceKind)
	require.Equal(t, "DELIVERED", attempts[1].Result)
	require.Equal(t, receipt.AttemptID, attempts[1].ID)
	require.Error(t, f.Retry(ctx, f.job.TenantID, f.job.DispatchID, uuid.NewV4().String()))
	require.NoError(t, f.tx(ctx, f.job.TenantID, func(ctx context.Context) error {
		var count struct{ Total, Disputed int }
		q := f.db.Conn(ctx).Raw(`SELECT count(*) AS total,count(*) FILTER (WHERE is_disputed) AS disputed
			FROM notify_receipt WHERE tenant_id=? AND source_attempt_id=? AND created_at>=? AND created_at<=?`,
			f.job.TenantID, receipt.AttemptID, receipt.ObservedAt, f.now())
		if err := one(q, &count); err != nil {
			return err
		}
		require.Equal(t, 2, count.Total)
		require.Equal(t, 1, count.Disputed)
		return nil
	}))
	f.noWork(t)
}

func testRecovery(t *testing.T, f *fixture) {
	ctx := t.Context()
	f.push(t)
	token, m := f.issueMaterial(t)
	f.clock.Advance(500 * time.Millisecond)
	accepted := f.observation(token, m, biz.Accepted, biz.Evidence{Kind: "SMS_ACCEPTED", ProviderRef: "fixed"})
	f.clock.Advance(31 * time.Second)
	f.noWork(t)
	u := f.current(t)
	require.Equal(t, "UNKNOWN", u.State)
	require.True(t, u.ReceiptPending)
	require.Error(t, f.Retry(ctx, f.job.TenantID, f.job.DispatchID, uuid.NewV4().String()))
	out, err := f.Report(ctx, accepted)
	require.NoError(t, err)
	require.Equal(t, biz.Accepted, out.Result)
	f.clock.Advance(2 * time.Minute)
	q, key := f.issueMaterial(t)
	require.Equal(t, biz.Query, key.Operation)
	require.Equal(t, "fixed", key.Lookup.ProviderRef)
	missing := f.observation(q, key, biz.Pending, biz.Evidence{Reason: "WAITING"})
	f.clock.Advance(31 * time.Second)
	f.noWork(t)
	require.Equal(t, "ACCEPTED", f.current(t).State)
	_, err = f.Report(ctx, missing)
	require.NoError(t, err)
	require.Equal(t, "ACCEPTED", f.current(t).State)
	f.clock.Set(accepted.StartedAt.Add(24 * time.Hour))
	q, key = f.issueMaterial(t)
	require.Equal(t, "UNKNOWN", f.current(t).State)
	require.Equal(t, "RECEIPT_TIMEOUT", f.current(t).Reason)
	failed := f.observation(q, key, biz.Failed, biz.Evidence{Kind: "SMS_REPORT", ProviderRef: "wrong"})
	_, err = f.Report(ctx, failed)
	require.Error(t, err)
	failed.Evidence.ProviderRef = "fixed"
	_, err = f.Report(ctx, failed)
	require.NoError(t, err)
	u = f.current(t)
	require.Equal(t, "FAILED", u.State)
	require.False(t, u.Retryable)
	require.False(t, u.ReceiptPending)
	require.True(t, u.AcceptedAt.Equal(accepted.ObservedAt))
	f.clock.Advance(72 * time.Hour)
	f.noWork(t)
	require.Len(t, f.attemptList(t), 3)
}

func testDeadline(t *testing.T, f *fixture) {
	ctx := t.Context()
	f.push(t)
	c, token := request(f.take(t))
	g, err := f.Arm(ctx, c)
	require.NoError(t, err)
	token.AttemptID = g.AttemptID
	f.clock.Set(g.StartBefore)
	_, err = f.Material(ctx, token)
	require.Error(t, err)
	f.clock.Advance(31 * time.Second)
	f.noWork(t)
	u := f.current(t)
	require.Equal(t, "UNKNOWN", u.State)
	require.True(t, u.ReceiptPending)
	f.clock.Set(u.ReconcileUntil)
	f.noWork(t)
	require.False(t, f.current(t).ReceiptPending)
	require.Len(t, f.attemptList(t), 1)
	f.clock.Advance(91 * 24 * time.Hour)
	_, err = f.Purge(ctx, f.job.TenantID, f.now().Add(-90*24*time.Hour), 500)
	require.NoError(t, err)
	require.Equal(t, "UNKNOWN", f.current(t).State)
	f.clock.Advance(35 * 24 * time.Hour)
	now := f.now()
	require.NoError(t, f.db.InTx(db.WithTenant(ctx, audit.PlatformTenantID), func(ctx context.Context) error {
		return f.db.Conn(ctx).Exec(`INSERT INTO notify_check
			(id,tenant_id,planned_date,gap_days,checked_count,issue_count,finished_at,created_at,
			updated_at,created_by,updated_by) VALUES (?,?,?,0,1,0,?,?,?,'notify','notify')`,
			f.id(), audit.PlatformTenantID, now, now, now, now).Error
	}))
	_, err = f.partman.Maintain(ctx)
	require.NoError(t, err)
	n, err := f.Purge(ctx, f.job.TenantID, f.now().Add(-90*24*time.Hour), 500)
	require.NoError(t, err)
	require.Positive(t, n)
	_, err = f.Lookup(ctx, f.job.TenantID, f.job.DispatchID)
	require.Error(t, err)
}

func testSignedReceipt(t *testing.T, f *fixture) {
	ctx := t.Context()
	f.signed()
	f.push(t)
	token, m := f.issueMaterial(t)
	require.Empty(t, m.Endpoint.ReceiptKey)
	require.Empty(t, m.Endpoint.QueryURL)
	digest, err := adapter.WebhookDigest(m)
	require.NoError(t, err)
	body, err := biz.Encode(map[string]any{
		"messageId": m.DispatchID, "requestSha256": digest, "state": "COMMITTED", "version": 1,
		"receiptId": "proof-1", "committedAt": f.now(),
	})
	require.NoError(t, err)
	r := f.observation(token, m, biz.Accepted, biz.Evidence{
		Kind: "HTTP_ACCEPTED", ReceiptBody: body, ReceiptSignature: egress.Sign(m.Endpoint.SigningKey, f.now(), body),
	})
	out, err := f.Report(ctx, r)
	require.NoError(t, err)
	require.Equal(t, biz.Accepted, out.Result)
	require.Equal(t, "RECEIPT_INVALID", f.current(t).Reason)
	f.clock.Advance(6 * time.Second)
	query, q := f.issueMaterial(t)
	require.Equal(t, biz.Query, q.Operation)
	require.Empty(t, q.Content)
	require.Empty(t, q.Endpoint.ReceiptKey)
	require.Empty(t, q.Endpoint.URL)
	require.Equal(t, digest, q.Lookup.RequestDigest)
	r = f.observation(query, q, biz.Pending, biz.Evidence{
		Reason: "NO_RECEIPT", ReceiptBody: body, ReceiptSignature: egress.Sign(f.job.Endpoint.ReceiptKey, f.now(), body),
	})
	out, err = f.Report(ctx, r)
	require.NoError(t, err)
	require.Equal(t, biz.Delivered, out.Result)
	require.Equal(t, "WEBHOOK_COMMITTED", f.current(t).EvidenceKind)
	require.False(t, f.current(t).ReceiptPending)
}

func testCompensation(t *testing.T, f *fixture) {
	ctx := t.Context()
	f.smtp()
	f.push(t)
	for i := 1; i <= 6; i++ {
		if i >= 5 {
			id := uuid.NewV4().String()
			require.True(t, f.current(t).Retryable)
			require.NoError(t, f.Retry(ctx, f.job.TenantID, f.job.DispatchID, id))
			require.NoError(t, f.Retry(ctx, f.job.TenantID, f.job.DispatchID, id))
			require.Empty(t, f.current(t).State)
		}
		token, m := f.issueMaterial(t)
		require.Equal(t, biz.Send, m.Operation)
		r := f.observation(token, m, biz.Rejected, biz.Evidence{Reason: "TEMPORARY"})
		_, err := f.Report(ctx, r)
		require.NoError(t, err)
		require.Len(t, f.attemptList(t), i)
		if i < 4 {
			f.noWork(t)
			f.clock.Advance(150 * time.Second)
		}
	}
	require.Equal(t, "FAILED", f.current(t).State)
	require.False(t, f.current(t).Retryable)
	require.Error(t, f.Retry(ctx, f.job.TenantID, f.job.DispatchID, uuid.NewV4().String()))
}

func testBudget(t *testing.T, f *fixture) {
	ctx := t.Context()
	f.clock.Advance(20 * time.Second)
	f.job.Content.SMSUnits = 1000
	f.push(t)
	key, m := f.issueMaterial(t)
	r := f.observation(key, m, biz.Unknown, biz.Evidence{Reason: "SERVICE"})
	_, err := f.Report(ctx, r)
	require.NoError(t, err)
	require.Equal(t, "UNKNOWN", f.current(t).State)
	require.False(t, f.current(t).ReceiptPending)
	f.job.DispatchID = f.id()
	f.job.Content.Destination = "+8613900000000"
	f.job.Content.SMSUnits = 1
	f.push(t)
	f.armDenied(t)
	require.Equal(t, "BUDGET", f.current(t).Reason)
	require.Empty(t, f.attemptList(t))
	f.job.Purpose = "PROBE"
	f.job.Operation = biz.Probe
	f.job.Content = biz.Content{}
	for i := range 10 {
		f.job.DispatchID = f.id()
		f.push(t)
		key, m = f.issueMaterial(t)
		require.Empty(t, m.Endpoint)
		require.Empty(t, m.Content)
		r = f.observation(key, m, biz.Connected, biz.Evidence{Kind: "TLS"})
		_, err = f.Report(ctx, r)
		require.NoError(t, err)
		require.Equal(t, "CONNECTED", f.current(t).State)
		require.Len(t, f.attemptList(t), 1, i)
	}
	f.job.DispatchID = f.id()
	require.Equal(t, errorx.ReasonRateLimited, errorx.From(f.Enqueue(ctx, f.job)).Reason())
}
