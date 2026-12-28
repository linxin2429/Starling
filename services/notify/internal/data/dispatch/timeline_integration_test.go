//go:build integration

package dispatch

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/egress"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
	"github.com/linxin2429/Starling/services/notify/internal/data/adapter"
)

func testReplica(t *testing.T, f *fixture) {
	ctx := t.Context()
	f.push(t)
	first := f.take(t)
	peer, err := New(f.db, f.platform, f.env, f.clock, f.ids, f.key, f.auth, nil, f.limits, f.gate, "second-test")
	require.NoError(t, err)
	for range 2 {
		next, err := peer.pickup(ctx, emptyCursor)
		require.NoError(t, err)
		require.Equal(t, emptyCursor, next)
	}
	second, err := peer.Offer(ctx)
	require.NoError(t, err)
	require.Equal(t, first, second)
	require.Len(t, peer.hints.queue, 1)
	c, token := request(first)
	g, err := peer.Arm(ctx, c)
	require.NoError(t, err)
	other, _ := request(second)
	_, err = f.Arm(ctx, other)
	require.Error(t, err)
	token.AttemptID = g.AttemptID
	m, err := f.Material(ctx, token)
	require.NoError(t, err)
	require.NoError(t, f.tx(ctx, f.job.TenantID, func(ctx context.Context) error {
		a, err := f.attempt(ctx, f.job.TenantID, token.AttemptID)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(token.Proof)
		require.Equal(t, sum[:], a.ProofHash)
		var count int
		q := f.db.Conn(ctx).Raw(`SELECT count(id) FROM notify_attempt WHERE tenant_id=? AND id=?
			AND material_cipher IS NULL AND key_version IS NULL AND material_at IS NOT NULL`,
			f.job.TenantID, token.AttemptID)
		if err := one(q, &count); err != nil {
			return err
		}
		require.Equal(t, 1, count)
		return nil
	}))
	r := f.observation(token, m, biz.Accepted, biz.Evidence{Kind: "SMS_ACCEPTED", ProviderRef: "exact"})
	_, err = peer.Report(ctx, r)
	require.NoError(t, err)
	_, err = f.Report(ctx, r)
	require.NoError(t, err)
	require.Len(t, f.attemptList(t), 1)
	require.Len(t, f.auth.updates, 1)
	testRLS(t, f)
}

func testRLS(t *testing.T, f *fixture) {
	t.Helper()
	err := f.db.InTx(t.Context(), func(context.Context) error { return nil })
	require.Error(t, err)
	for _, table := range []string{
		"notify_dispatch", "notify_dispatch_due", "notify_dispatch_work", "notify_attempt", "notify_attempt_key",
		"notify_receipt", "notify_receipt_key", "notify_slot", "notify_budget", "notify_circuit",
	} {
		err := f.tx(t.Context(), f.id(), func(ctx context.Context) error {
			var total int
			q := f.db.Conn(ctx).Raw("SELECT count(id) FROM "+table+" WHERE tenant_id=?", f.job.TenantID)
			if err := one(q, &total); err != nil {
				return err
			}
			require.Zero(t, total, table)
			if table == "notify_receipt" {
				return nil
			}
			tx := f.db.Conn(ctx).Exec("UPDATE "+table+" SET updated_by='foreign' WHERE tenant_id=?", f.job.TenantID)
			require.Zero(t, tx.RowsAffected, table)
			return tx.Error
		})
		require.NoError(t, err)
	}
}

func testWindows(t *testing.T, f *fixture) {
	f.job.Channel = biz.TencentSMS
	f.job.Endpoint = biz.Endpoint{
		SDKAppID: "123", SecretID: "sample", SecretKey: uuid.NewV4().String(),
		SignName: "提醒", Region: "ap-shanghai",
	}
	f.push(t)
	token, m := f.issueMaterial(t)
	start := f.now()
	send := f.observation(token, m, biz.Accepted, biz.Evidence{Kind: "SMS_ACCEPTED", ProviderRef: "precise"})
	_, err := f.Report(t.Context(), send)
	require.NoError(t, err)
	for _, offset := range []time.Duration{
		34 * time.Second, 133 * time.Second, 12 * time.Minute, 70 * time.Minute,
		7 * time.Hour, 24 * time.Hour, 48 * time.Hour, 71 * time.Hour,
	} {
		f.clock.Set(start.Add(offset))
		key, q := f.issueMaterial(t)
		require.Equal(t, biz.Query, q.Operation)
		require.True(t, q.Deadline.Equal(start.Add(biz.ObservationAge)))
		require.True(t, q.Lookup.StartedAt.Equal(start))
		require.Equal(t, "precise", q.Lookup.ProviderRef)
		require.Empty(t, q.Content)
		require.Empty(t, q.Endpoint.SignName)
		r := f.observation(key, q, biz.Pending, biz.Evidence{Reason: "WAITING"})
		_, err = f.Report(t.Context(), r)
		require.NoError(t, err)
		u := f.current(t)
		require.True(t, u.ReceiptPending)
		if offset < 24*time.Hour {
			require.Equal(t, "ACCEPTED", u.State)
		} else {
			require.Equal(t, "UNKNOWN", u.State)
		}
	}
	f.clock.Set(start.Add(72 * time.Hour))
	f.noWork(t)
	u := f.current(t)
	require.False(t, u.ReceiptPending)
	require.Equal(t, "UNKNOWN", u.State)
	require.Len(t, f.attemptList(t), 9)
	require.NoError(t, f.tx(t.Context(), u.TenantID, func(ctx context.Context) error {
		var n int
		q := f.db.Conn(ctx).Raw(`SELECT count(id) FROM notify_attempt WHERE tenant_id=? AND dispatch_id=?
			AND (provider_ref_cipher IS NOT NULL OR material_cipher IS NOT NULL)`, u.TenantID, u.DispatchID)
		if err := one(q, &n); err != nil {
			return err
		}
		require.Zero(t, n)
		return nil
	}))
}

func testSlotsAndCredentials(t *testing.T, f *fixture) {
	ctx := t.Context()
	f.push(t)
	first, m := f.issueMaterial(t)
	f.job.DispatchID = f.id()
	f.job.Endpoint.AccessKeySecret = uuid.NewV4().String()
	f.auth.permit.CredentialRevision = 2
	f.push(t)
	second, n := f.issueMaterial(t)
	require.EqualValues(t, 2, n.CredentialRevision)
	require.NotEqual(t, m.Endpoint.AccessKeySecret, n.Endpoint.AccessKeySecret)
	f.job.DispatchID = f.id()
	f.push(t)
	f.armDenied(t)
	require.Empty(t, f.current(t).State)
	_, err := f.Report(ctx, f.observation(first, m, biz.NotSent, biz.Evidence{Reason: "IDENTITY"}))
	require.NoError(t, err)
	_, err = f.Report(ctx, f.observation(second, n, biz.Unknown, biz.Evidence{Reason: "TRANSPORT"}))
	require.NoError(t, err)
	f.clock.Advance(250 * time.Millisecond)
	third, v := f.issueMaterial(t)
	_, err = f.Report(ctx, f.observation(third, v, biz.Rejected, biz.Evidence{Reason: "RATE_LIMIT", RetryAfterSeconds: 45}))
	require.NoError(t, err)
	f.clock.Advance(30 * time.Second)
	f.noWork(t)
	f.job.DispatchID = f.id()
	f.push(t)
	f.armDenied(t)
	require.Empty(t, f.current(t).State)
	f.auth.permit.CredentialRevision = 1
	f.job.DispatchID = f.id()
	f.push(t)
	f.armDenied(t)
	require.Equal(t, "BLOCKED", f.current(t).Reason)
}

func testSignedInline(t *testing.T, f *fixture) {
	ctx := t.Context()
	f.signed()
	f.push(t)
	token, m := f.issueMaterial(t)
	digest, err := adapter.WebhookDigest(m)
	require.NoError(t, err)
	raw, err := biz.Encode(map[string]any{
		"messageId": m.DispatchID, "requestSha256": digest, "state": "COMMITTED", "version": 1,
		"receiptId": "one", "committedAt": f.now(),
	})
	require.NoError(t, err)
	r := f.observation(token, m, biz.Accepted, biz.Evidence{
		Kind: "HTTP_ACCEPTED", ReceiptBody: raw,
		ReceiptSignature: egress.Sign(f.job.Endpoint.ReceiptKey, f.now(), raw),
	})
	bad := r
	bad.StartedAt = m.StartBefore
	bad.ObservedAt = m.StartBefore
	_, err = f.Report(ctx, bad)
	require.Error(t, err)
	bad = r
	bad.Evidence.TargetKey = secretBytes()
	_, err = f.Report(ctx, bad)
	require.Error(t, err)
	out, err := f.Report(ctx, r)
	require.NoError(t, err)
	require.Equal(t, biz.Delivered, out.Result)
	require.Equal(t, "DELIVERED", f.current(t).State)
	require.False(t, f.current(t).ReceiptPending)
	f.clock.Advance(24 * time.Hour)
	f.noWork(t)
}

func testLocalStop(t *testing.T, f *fixture) {
	f.job.Channel = biz.AliVoice
	f.job.Endpoint.SignName = ""
	f.push(t)
	token, m := f.issueMaterial(t)
	out, err := f.Report(t.Context(), f.observation(token, m, biz.Accepted,
		biz.Evidence{Kind: "VOICE_ACCEPTED", ProviderRef: "call"}))
	require.NoError(t, err)
	require.Equal(t, biz.Accepted, out.Result)
	f.clock.Advance(6 * time.Minute)
	f.auth.permit.Allowed = false
	f.armDenied(t)
	f.clock.Advance(time.Hour)
	f.noWork(t)
	u := f.current(t)
	require.Equal(t, "ACCEPTED", u.State)
	f.clock.Set(u.ReconcileUntil.Add(-48 * time.Hour))
	f.noWork(t)
	require.Equal(t, "UNKNOWN", f.current(t).State)
	f.clock.Set(u.ReconcileUntil)
	f.noWork(t)
	require.False(t, f.current(t).ReceiptPending)
	require.Len(t, f.attemptList(t), 1)
}

func testRun(t *testing.T, f *fixture) {
	f.job.Operation = biz.Probe
	f.job.Purpose = "PROBE"
	f.job.Content = biz.Content{}
	f.job.ExpiresAt = f.now().Add(10 * time.Second)
	f.push(t)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- f.Run(ctx) }()
	require.Equal(t, "notify.dispatch", f.Name())
	require.Eventually(t, func() bool {
		o, err := f.Offer(ctx)
		return err == nil && o.JobID != ""
	}, 3*time.Second, time.Millisecond)
	cancel()
	require.NoError(t, <-done)
	_, err := f.Offer(ctx)
	require.Error(t, err)
	f.clock.Advance(10 * time.Second)
	f.noWork(t)
	require.Equal(t, "FAILED", f.current(t).State)
	require.Empty(t, f.attemptList(t))
}

func testDispatchSLI(t *testing.T, f *fixture) {
	ctx := t.Context()
	type sli struct {
		Due, Settled time.Time
		Result       string
		Elapsed      int64
	}
	read := func() sli {
		var r sli
		require.NoError(t, f.tx(ctx, f.job.TenantID, func(ctx context.Context) error {
			return one(f.db.Conn(ctx).Raw(`SELECT sli_due_at AS due,sli_settled_at AS settled,sli_result AS result,sli_elapsed_us AS elapsed
				FROM notify_dispatch WHERE tenant_id=? AND id=?`, f.job.TenantID, f.job.DispatchID), &r)
		}))
		return r
	}
	f.limits = biz.RetryLimits{AutoLimit: 1}
	f.push(t)
	f.limits = biz.RetryLimits{AutoLimit: 4, ManualLimit: 2}
	now := f.now()
	require.True(t, read().Due.Equal(now.Add(5*time.Second)))
	f.clock.Advance(6 * time.Second)
	require.NoError(t, f.snapshot(ctx))
	got := read()
	require.Equal(t, "timeout", got.Result)
	f.checkDispatchMetrics(t, 1, 0)
	require.Equal(t, int64(6000000), got.Elapsed)
	require.True(t, got.Settled.Equal(f.now()))
	token, m := f.issueMaterial(t)
	_, err := f.Report(ctx, f.observation(token, m, biz.Rejected, biz.Evidence{Reason: "TEMPORARY"}))
	require.NoError(t, err)
	current := f.current(t)
	require.Equal(t, "FAILED", current.State)
	require.False(t, current.Retryable)
	require.Error(t, f.Retry(ctx, f.job.TenantID, f.job.DispatchID, f.id()))
	require.Equal(t, got, read())
	f.checkDispatchMetrics(t, 1, 1)

	f.clock.Advance(2 * time.Minute)
	f.job.DispatchID, f.job.ObjectID = f.id(), f.id()
	f.job.DueAt = f.now()
	f.push(t)
	token, m = f.issueMaterial(t)
	reply := f.observation(token, m, biz.Rejected, biz.Evidence{Reason: "TEMPORARY"})
	f.clock.Advance(6 * time.Second)
	require.NoError(t, f.snapshot(ctx))
	require.Zero(t, read().Settled)
	_, err = f.Report(ctx, reply)
	require.NoError(t, err)
	require.Equal(t, "ok", read().Result)
	require.Empty(t, f.current(t).State)
	f.clock.Advance(30 * time.Second)
	f.limits = biz.RetryLimits{AutoLimit: 1}
	claim, _ := request(f.take(t))
	_, err = f.Arm(ctx, claim)
	require.Error(t, err)
	require.Equal(t, "RETRY_LIMIT", f.current(t).Reason)
	f.checkDispatchMetrics(t, 2, 2)
	require.Equal(t, "ok", read().Result)
}

func testOverlappingReports(t *testing.T, f *fixture) {
	ctx := t.Context()
	f.push(t)
	token, m := f.issueMaterial(t)
	accepted := f.observation(token, m, biz.Accepted, biz.Evidence{Kind: "SMS_ACCEPTED", ProviderRef: "primary"})
	_, err := f.Report(ctx, accepted)
	require.NoError(t, err)
	f.clock.Advance(34 * time.Second)
	token1, q1 := f.issueMaterial(t)
	delivered := f.observation(token1, q1, biz.Delivered, biz.Evidence{Kind: "SMS_REPORT", ProviderRef: "primary"})
	f.clock.Advance(31 * time.Second)
	f.noWork(t)
	f.clock.Advance(2 * time.Minute)
	token2, q2 := f.issueMaterial(t)
	out, err := f.Report(ctx, delivered)
	require.NoError(t, err)
	require.False(t, out.Disputed)
	require.Equal(t, "DELIVERED", f.current(t).State)
	wrong := f.observation(token2, q2, biz.Failed, biz.Evidence{Kind: "SMS_REPORT", ProviderRef: "another"})
	_, err = f.Report(ctx, wrong)
	require.Error(t, err)
	pending := f.observation(token2, q2, biz.Pending, biz.Evidence{Reason: "WAITING"})
	out, err = f.Report(ctx, pending)
	require.NoError(t, err)
	require.False(t, out.Disputed)
	require.Equal(t, "DELIVERED", f.current(t).State)
	replay := accepted
	replay.RequestID = pending.RequestID
	_, err = f.Report(ctx, replay)
	require.Error(t, err)
	replay.RequestID = uuid.NewV4().String()
	replay.Evidence.ProviderRef = "conflicting"
	out, err = f.Report(ctx, replay)
	require.NoError(t, err)
	require.True(t, out.Disputed)
	require.Equal(t, "DELIVERED", f.current(t).State)
	require.Equal(t, "DISPUTED", f.current(t).Reason)
	wrong.Evidence.ProviderRef = "primary"
	out, err = f.Report(ctx, wrong)
	require.NoError(t, err)
	require.True(t, out.Disputed)
	require.Equal(t, "DELIVERED", f.current(t).State)
}

func testLostWebhook(t *testing.T, f *fixture) {
	ctx := t.Context()
	f.signed()
	f.push(t)
	token, m := f.issueMaterial(t)
	accepted := f.observation(token, m, biz.Accepted, biz.Evidence{Kind: "HTTP_ACCEPTED"})
	f.clock.Advance(31 * time.Second)
	f.noWork(t)
	require.Equal(t, "UNKNOWN", f.current(t).State)
	f.clock.Advance(2 * time.Minute)
	q, lookup := f.issueMaterial(t)
	require.True(t, lookup.Lookup.StartedAt.Equal(accepted.StartedAt))
	require.NotEmpty(t, lookup.Lookup.RequestDigest)
	_, err := f.Report(ctx, accepted)
	require.NoError(t, err)
	require.Equal(t, "ACCEPTED", f.current(t).State)
	missing := f.observation(q, lookup, biz.Pending, biz.Evidence{Reason: "NOT_FOUND"})
	out, err := f.Report(ctx, missing)
	require.NoError(t, err)
	require.False(t, out.Disputed)
	require.Equal(t, "ACCEPTED", f.current(t).State)
}

func testWake(t *testing.T, f *fixture) {
	ctx := t.Context()
	f.smtp()
	push := func() { f.job.DispatchID, f.job.ObjectID = f.id(), f.id(); f.push(t) }
	accept := func(token biz.Token, m biz.Material) {
		_, err := f.Report(ctx, f.observation(token, m, biz.Accepted, biz.Evidence{Kind: "RELAY_ACCEPTED"}))
		require.NoError(t, err)
	}
	push()
	first := f.job.DispatchID
	f.auth.authErr = conflict()
	f.armDenied(t)
	f.clock.Advance(time.Second)
	f.armDenied(t)
	f.noWork(t)
	f.auth.authErr = nil
	push()
	token, m := f.issueMaterial(t)
	require.Equal(t, f.job.DispatchID, m.DispatchID)
	accept(token, m)
	token, m = f.issueMaterial(t)
	require.Equal(t, first, m.DispatchID)
	accept(token, m)
	f.clock.Advance(2 * time.Second)
	push()
	d, _, err := f.freeze(f.job)
	require.NoError(t, err)
	key := f.circuitKey(d, biz.Send, 1)
	require.NoError(t, f.tx(ctx, d.TenantID, func(ctx context.Context) error {
		if err := f.lock(ctx, d.TenantID); err != nil {
			return err
		}
		return f.saveCircuit(ctx, d.TenantID, key, biz.Circuit{OpenUntil: f.now(), Cooldown: 30})
	}))
	token, m = f.issueMaterial(t)
	push()
	f.armDenied(t)
	f.noWork(t)
	accept(token, m)
	token, m = f.issueMaterial(t)
	require.Equal(t, f.job.DispatchID, m.DispatchID)
	accept(token, m)
	f.noWork(t)
}

func testFrozenGrant(t *testing.T, f *fixture) {
	ctx := t.Context()
	f.auth.permit.QueryGrant = nil
	f.push(t)
	f.armDenied(t)
	require.Equal(t, "SUPPRESSED", f.current(t).State)
	f.job.DispatchID, f.job.ObjectID = f.id(), f.id()
	f.auth.permit.QueryGrant = secretBytes()
	f.push(t)
	token, m := f.issueMaterial(t)
	_, err := f.Report(ctx, f.observation(token, m, biz.Accepted,
		biz.Evidence{Kind: "SMS_ACCEPTED", ProviderRef: "ref"}))
	require.NoError(t, err)
	f.auth.permit.QueryGrant = secretBytes()
	f.clock.Advance(34 * time.Second)
	f.armDenied(t)
	require.Len(t, f.attemptList(t), 1)
	require.Equal(t, "ACCEPTED", f.current(t).State)
	f.clock.Advance(time.Hour)
	f.noWork(t)
	f.clock.Set(f.current(t).ReconcileUntil)
	f.noWork(t)
	require.False(t, f.current(t).ReceiptPending)
}

func testDamagedEnvelope(t *testing.T, f *fixture) {
	ctx := t.Context()
	f.signed()
	f.push(t)
	claim, token := request(f.take(t))
	grant, err := f.Arm(ctx, claim)
	require.NoError(t, err)
	token.AttemptID = grant.AttemptID
	armed := f.now()
	require.NoError(t, f.tx(ctx, token.TenantID, func(ctx context.Context) error {
		return once(f.db.Conn(ctx).Exec(`UPDATE notify_attempt SET material_cipher=?,provider_ref_cipher=?,
			updated_at=?,updated_by='test' WHERE tenant_id=? AND id=? AND created_at=?`,
			secretBytes(), secretBytes(), armed, token.TenantID, token.AttemptID, armed))
	}))
	material, err := f.Material(ctx, token)
	require.Error(t, err)
	require.Zero(t, material)
	f.clock.Advance(31 * time.Second)
	f.noWork(t)
	u := f.current(t)
	require.Equal(t, "UNKNOWN", u.State)
	require.True(t, u.ReceiptPending)
	f.clock.Advance(2 * time.Minute)
	f.armDenied(t)
	require.Len(t, f.attemptList(t), 1)
	f.clock.Set(u.ReconcileUntil)
	f.noWork(t)
	require.False(t, f.current(t).ReceiptPending)
	require.NoError(t, f.tx(ctx, token.TenantID, func(ctx context.Context) error {
		var cleared bool
		q := f.db.Conn(ctx).Raw(`SELECT material_cipher IS NULL AND provider_ref_cipher IS NULL AND material_at IS NULL
			FROM notify_attempt WHERE tenant_id=? AND id=? AND created_at=?`, token.TenantID, token.AttemptID, armed)
		if err := one(q, &cleared); err != nil {
			return err
		}
		require.True(t, cleared)
		return nil
	}))
}
