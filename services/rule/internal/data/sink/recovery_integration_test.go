//go:build integration

package sink

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func (f *fixture) ready(t *testing.T) wf.Dispatch {
	t.Helper()
	a := f.freeze(t)
	f.publish(t, "ok")
	require.NoError(t, f.worker.Accept(t.Context(), f.pointer(a)))
	f.result(t, a, wf.Accepted)
	return a
}

func (f *fixture) idle(t *testing.T, probe bool) {
	t.Helper()
	_, ok, err := f.worker.Claim(t.Context(), f.actor.Tenant, probe)
	require.NoError(t, err)
	require.False(t, ok)
}

func (f *fixture) start(t *testing.T, purpose string) (biz.Lease, *biz.Material) {
	t.Helper()
	l := f.claim(t, purpose == biz.ProbeOnly)
	require.Equal(t, purpose, l.Purpose)
	m := f.issue(t, l)
	require.NoError(t, f.worker.CheckLease(t.Context(), l))
	require.NoError(t, f.worker.Start(t.Context(), l, m.PermitUntil))
	require.Error(t, f.worker.Start(t.Context(), l, m.PermitUntil))
	return l, m
}

func (f *fixture) gate(enabled bool) {
	f.External = func(tenant string) bool { return enabled && tenant == f.actor.Tenant }
	f.worker.External = f.External
}

func (f *fixture) rollback(t *testing.T) {
	t.Helper()
	a := f.freeze(t)
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{ID: owner("north"), Type: principal.TypeService})
	f.gate(false)
	_, err := f.Lookup(ctx, a.TenantID, f.target.ID, f.target.ActiveRevision)
	require.ErrorIs(t, err, biz.ErrDenied)
	for _, op := range []string{biz.Test, biz.Publish, biz.Enable, biz.Activate, biz.Reset} {
		_, err = f.Change(f.user(t), f.actor, biz.Change{Operation: op, TargetID: f.target.ID, Expected: f.target.Revision})
		require.ErrorIs(t, err, biz.ErrDenied)
	}
	f.publish(t, "")
	f.gate(true)
	f.publish(t, "ok")
	f.gate(false)
	require.NoError(t, f.worker.Accept(ctx, f.pointer(a)))
	f.result(t, a, wf.Accepted)
	f.idle(t, false)
	f.idle(t, true)
	f.gate(true)
	l := f.claim(t, false)
	f.gate(false)
	m, err := f.Issue(ctx, ticket(l))
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.Nil(t, m)
	f.gate(true)
	m = f.issue(t, l)
	f.gate(false)
	require.ErrorIs(t, f.worker.Start(ctx, l, m.PermitUntil), biz.ErrDenied)
	require.NoError(t, f.worker.Settle(ctx, l, biz.Outcome{Kind: biz.Deferred, Reason: "PAUSED"}))
	f.clk.Advance(time.Second)
	f.idle(t, false)
	f.gate(true)
	write, material := f.start(t, biz.Send)
	f.gate(false)
	require.NoError(t, f.worker.Settle(ctx, write, biz.Result(biz.Ambiguous, "TIMEOUT", nil)))
	f.clk.Advance(5 * time.Second)
	query, read := f.start(t, biz.Query)
	require.Empty(t, read.Payload)
	require.Empty(t, read.Signature)
	require.Empty(t, read.Credential.SigningKey)
	require.True(t, read.Credential.TransportFor(&read.Config))
	require.Equal(t, material.Digest, read.Digest)
	require.NoError(t, f.worker.Settle(ctx, query, biz.Result(biz.Absent, "MISSING", nil)))
	f.clk.Advance(55 * time.Second)
	query, _ = f.start(t, biz.Query)
	require.NoError(t, f.worker.Settle(ctx, query, biz.Result(biz.Conflict, "DIFFERENT", nil)))
	f.result(t, a, wf.Unknown)
	require.Error(t, f.Retry(ctx, a.TenantID, a.ActionID, uuid.NewV4().String()))
	f.clk.Advance(time.Hour)
	require.NoError(t, f.Sweep(ctx, a.TenantID))
	f.manualQuery(t, a, query.WorkID)
}

func (f *fixture) manualQuery(t *testing.T, a wf.Dispatch, delivery string) {
	t.Helper()
	ctx := t.Context()
	d, err := f.GetDelivery(ctx, f.actor, f.target.ID, delivery)
	require.NoError(t, err)
	require.Equal(t, biz.Unknown, d.State)
	c := biz.Change{
		Operation: biz.Reconcile, DeliveryID: d.ID, Revision: d.Revision,
		RequestID: uuid.NewV4().String(), RequestDigest: sha256.Sum256([]byte(delivery)),
	}
	r := f.change(t, c)
	require.True(t, r.Delivery.ManualQuery)
	// 重放的结果由保存的 JSON 恢复，时间可能使用另一种时区表示，按序列化内容比较。
	first, err := json.Marshal(r)
	require.NoError(t, err)
	replayed, err := json.Marshal(f.change(t, c))
	require.NoError(t, err)
	require.JSONEq(t, string(first), string(replayed))
	q, m := f.start(t, biz.Query)
	require.Empty(t, m.Payload)
	require.LessOrEqual(t, m.Deadline.Sub(f.now()), 30*time.Second)
	require.NoError(t, f.worker.Settle(ctx, q, biz.Result(biz.Confirmed, "MATCH", []byte("digest"))))
	f.result(t, a, wf.Succeeded)
	f.idle(t, false)
}

type failedWriter struct{}

func (failedWriter) Add(context.Context, *gorm.DB, mq.Event) error {
	return errors.New("test: 审计事务回滚")
}

func (f *fixture) closure(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	a := f.ready(t)
	next := f.ready(t)
	l, _ := f.start(t, biz.Send)
	f.idle(t, false)
	f.clk.Advance(biz.LeasePeriod + time.Second)
	f.idle(t, false)
	f.result(t, a, wf.Unknown)
	require.ErrorIs(t, f.worker.Settle(ctx, l, biz.Result(biz.Confirmed, "LATE", []byte("late"))), biz.ErrConflict)
	f.result(t, a, wf.Unknown)
	f.idle(t, false)
	require.NoError(t, f.Sweep(ctx, a.TenantID))
	f.clk.Advance(biz.EvidenceWindow)
	writer := f.Audit
	refused, err := audit.NewRecorder("rule", failedWriter{}, audit.WithClock(f.clk))
	require.NoError(t, err)
	f.Audit = refused
	require.Error(t, f.Sweep(ctx, a.TenantID))
	f.Audit = writer
	stats, err := f.Stats(ctx, f.actor, f.target.ID)
	require.NoError(t, err)
	require.Equal(t, int64(2), stats.Count)
	require.NoError(t, f.Sweep(ctx, a.TenantID))
	require.NoError(t, f.Sweep(ctx, a.TenantID))
	d, err := f.GetDelivery(ctx, f.actor, f.target.ID, l.WorkID)
	require.NoError(t, err)
	require.Equal(t, biz.Unknown, d.State)
	require.NotZero(t, d.ClosedAt)
	stats, err = f.Stats(ctx, f.actor, f.target.ID)
	require.NoError(t, err)
	require.Equal(t, int64(1), stats.Count)
	f.idle(t, false)
	f.result(t, next, wf.Canceled)
	target, err := f.Get(ctx, f.actor, f.target.ID)
	require.NoError(t, err)
	require.Equal(t, biz.Disabled, target.State)
	_, err = f.Change(f.user(t), f.actor, biz.Change{TargetID: target.ID, Expected: target.Revision, Operation: biz.Enable})
	require.Error(t, err, "不允许旧串行修订越过未决的前序")
	f.clk.Advance(8 * 24 * time.Hour)
	require.NoError(t, f.Sweep(ctx, a.TenantID))
	_, err = f.Result(ctx, a.TenantID, a.ActionID)
	require.ErrorIs(t, err, biz.ErrNotFound)
}

func (f *fixture) retryAndPressure(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	a := f.freeze(t)
	f.publishErr = &jetstream.APIError{Code: 503, ErrorCode: 10077, Description: "maximum messages per subject exceeded"}
	f.publish(t, "target_full")
	r := f.result(t, a, wf.Failed)
	require.Equal(t, "TARGET_QUEUE_FULL", r.Reason)
	require.True(t, r.Retryable)
	request := uuid.NewV4().String()
	require.NoError(t, f.Retry(ctx, a.TenantID, a.ActionID, request))
	require.NoError(t, f.Retry(ctx, a.TenantID, a.ActionID, request))
	full := f.publishErr
	f.publishErr = context.DeadlineExceeded
	f.publish(t, "timeout")
	duplicate := f.published
	f.clk.Advance(time.Minute)
	f.publishErr = full
	f.publish(t, "target_full")
	f.result(t, a, "")
	f.clk.Advance(time.Minute)
	require.NoError(t, f.worker.Accept(ctx, f.pointer(a)))
	f.idle(t, false)
	f.publishErr = nil
	f.publish(t, "ok")
	require.Equal(t, duplicate, f.published)
	f.result(t, a, wf.Accepted)
	l, m := f.start(t, biz.Send)
	require.NoError(t, f.worker.Settle(ctx, l, biz.Result(biz.Rejected, "REJECTED", nil)))
	require.True(t, f.result(t, a, wf.Failed).Retryable)
	request = uuid.NewV4().String()
	require.NoError(t, f.Retry(ctx, a.TenantID, a.ActionID, request))
	require.NoError(t, f.Retry(ctx, a.TenantID, a.ActionID, request))
	again, material := f.start(t, biz.Send)
	require.Equal(t, m.Payload, material.Payload)
	require.Equal(t, m.Signature, material.Signature)
	require.NoError(t, f.worker.Settle(ctx, again, biz.Result(biz.Confirmed, "OK", nil)))
	f.result(t, a, wf.Succeeded)
	f.pressure(t)
}

func (f *fixture) pressure(t *testing.T) {
	t.Helper()
	f.probeGroup(t)
	f.adjustPressure(t)
}

func (f *fixture) probeGroup(t *testing.T) {
	t.Helper()
	tenant := f.actor.Tenant
	pool := NewPublisherPool(f.Store, nil, nil)
	_ = f.freeze(t)
	_ = f.freeze(t)
	r := &rotations{tenants: []string{tenant, tenant}, cursors: make([]string, 2)}
	for i := range 2 {
		turn, err := pool.runTurn(t.Context(), r, true)
		require.NoError(t, err)
		require.True(t, turn.ack.Load())
		require.NotEmpty(t, r.cursors[i])
		require.Equal(t, (i+1)%2, r.next)
	}
}

func (f *fixture) adjustPressure(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	tenant := f.actor.Tenant
	set := func(n int64) {
		t.Helper()
		require.NoError(t, f.tx(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
			return updated(tx.Exec(`UPDATE rule_sink_budget SET pending_count=?
                WHERE tenant_id=? AND scope_kind='TARGET'`, n, tenant))
		}))
	}
	set(4096)
	require.NoError(t, f.Backpressure(ctx, tenant, true))
	var b backlog
	require.NoError(t, f.measure(ctx, tenant, &b))
	require.Equal(t, 1.0, b.target.count)
	add := func() error {
		return f.tx(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
			return f.adjust(tx, tenant, f.target.ID, 1, 1, 1)
		})
	}
	require.ErrorIs(t, add(), biz.ErrUnavailable)
	set(2048)
	require.NoError(t, f.Backpressure(ctx, tenant, false))
	require.ErrorIs(t, add(), biz.ErrUnavailable)
	set(2047)
	require.NoError(t, f.Backpressure(ctx, tenant, false))
	require.NoError(t, add())
	set(4096)
	require.ErrorIs(t, add(), biz.ErrQuota)
}

func (f *fixture) access(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	tenant := f.actor.Tenant
	require.NoError(t, f.worker.login(ctx, tenant, "north"))
	require.ErrorIs(t, f.foreign.login(ctx, tenant, "north"), biz.ErrDenied)
	require.ErrorIs(t, f.login(ctx, tenant, "north"), biz.ErrDenied)
	a := f.freeze(t)
	require.ErrorIs(t, f.worker.tx(db.WithTenant(ctx, idgen.NewString()), tenant,
		func(context.Context, *gorm.DB) error { return nil }), biz.ErrDenied)
	for _, stmt := range []string{
		"SELECT secret_cipher FROM rule_sink_credential WHERE tenant_id=? LIMIT 1",
		"SELECT payload_cipher FROM rule_sink_dispatch WHERE tenant_id=? LIMIT 1",
		"SELECT payload FROM rule_replay WHERE tenant_id=? LIMIT 1",
		"UPDATE rule_sink SET state='ACTIVE' WHERE tenant_id=?",
		"UPDATE rule_sink_route SET group_name='north' WHERE tenant_id=?",
		"UPDATE rule_sink_runtime SET send_epoch=1 WHERE tenant_id=?",
	} {
		err := f.worker.tx(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
			return tx.Exec(stmt, tenant).Error
		})
		require.Error(t, err)
	}
	require.Error(t, f.worker.tx(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		return tx.Exec(`INSERT INTO mq_inbox(consumer,mid) VALUES('rule-sink-confirmed',?)`, a.ActionID).Error
	}))
	require.NoError(t, f.foreign.tx(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		var total int
		err := found(tx.Raw("SELECT count(*) FROM rule_sink_dispatch WHERE tenant_id=?", tenant).Scan(&total))
		require.Zero(t, total)
		return err
	}))
}

func (f *fixture) rotate(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	old := f.ready(t)
	rev := f.target.ActiveRevision
	next := f.credential()
	f.change(t, biz.Change{Operation: biz.Stage, Revision: rev, Credential: next})
	c := biz.Change{Operation: biz.Test, Revision: rev, CredentialVersion: 2}
	f.change(t, c)
	c.TargetID, c.Expected = f.target.ID, f.target.Revision
	_, err := f.Change(f.user(t), f.actor, c)
	require.ErrorIs(t, err, biz.ErrQuota)
	probe, _ := f.start(t, biz.ProbeOnly)
	require.NoError(t, f.worker.Settle(ctx, probe, biz.Result(biz.Confirmed, "OK", nil)))
	f.change(t, biz.Change{Operation: biz.Activate, Revision: rev, CredentialVersion: 2})
	require.Equal(t, int64(2), f.target.ActiveCredential)
	lease, m := f.start(t, biz.Send)
	require.Equal(t, old.ActionID, m.ActionID)
	require.Equal(t, next.SigningKey, m.Credential.SigningKey)
	require.Equal(t, int64(2), m.CredentialVersion)
	require.NotEqual(t, egress.Sign(next.SigningKey, old.EventTime, m.Payload), m.Signature,
		"存储型签名必须仍以冻结时的版本为准")
	require.NoError(t, f.worker.Settle(ctx, lease, biz.Result(biz.Confirmed, "OK", nil)))
	f.result(t, old, wf.Succeeded)
	f.clk.Advance(time.Minute)
	require.NoError(t, f.Sweep(ctx, old.TenantID))
	a := f.ready(t)
	l := f.claim(t, false)
	issued := f.issue(t, l)
	require.NoError(t, f.worker.CheckLease(ctx, l))
	f.change(t, biz.Change{Operation: biz.Revoke, Revision: rev, CredentialVersion: 2})
	require.ErrorIs(t, f.worker.CheckLease(ctx, l), biz.ErrDenied)
	require.ErrorIs(t, f.worker.Start(ctx, l, issued.PermitUntil), biz.ErrDenied)
	require.NoError(t, f.worker.Settle(ctx, l, biz.Result(biz.Revoked, "REVOKED", nil)))
	f.result(t, a, wf.Canceled)
	_, err = f.Lookup(ctx, a.TenantID, f.target.ID, rev)
	require.ErrorIs(t, err, biz.ErrState)
	require.Equal(t, biz.Disabled, f.target.State)
	f.bindings = 1
	_, err = f.Change(f.user(t), f.actor, biz.Change{Operation: biz.Delete, TargetID: f.target.ID, Expected: f.target.Revision})
	require.Error(t, err)
	f.bindings = 0
	f.change(t, biz.Change{Operation: biz.Delete})
	_, err = f.Get(ctx, f.actor, f.target.ID)
	require.ErrorIs(t, err, biz.ErrNotFound)
}

func (f *fixture) serialRetry(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	a := f.ready(t)
	l, _ := f.start(t, biz.Send)
	require.NoError(t, f.worker.Settle(ctx, l, biz.Result(biz.Rejected, "DENIED", nil)))
	f.result(t, a, wf.Failed)
	require.NoError(t, f.Retry(ctx, a.TenantID, a.ActionID, uuid.NewV4().String()))
	l, _ = f.start(t, biz.Send)
	require.NoError(t, f.worker.Settle(ctx, l, biz.Result(biz.Rejected, "DENIED", nil)))
	f.result(t, a, wf.Failed)
	f.ready(t)
	require.ErrorIs(t, f.Retry(ctx, a.TenantID, a.ActionID, uuid.NewV4().String()), biz.ErrState)
}

func (f *fixture) expire(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	tenant := f.actor.Tenant
	unpublished := f.freeze(t)
	f.publish(t, "ok")
	noAck := f.freeze(t)
	f.publishErr = context.DeadlineExceeded
	f.publish(t, "timeout")
	require.NoError(t, f.worker.Accept(ctx, f.pointer(noAck)))
	f.clk.Advance(31 * time.Minute)
	require.NoError(t, f.tx(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		if err := serialize(tx, tenant, unpublished.ActionID); err != nil {
			return err
		}
		require.NoError(t, f.Sweep(ctx, tenant))
		r, err := f.Result(ctx, tenant, unpublished.ActionID)
		require.NoError(t, err)
		require.Empty(t, r.Status, "接管事务尚未提交前跳过超时判定")
		return nil
	}))
	require.NoError(t, f.Sweep(ctx, tenant))
	f.idle(t, false)
	f.result(t, unpublished, wf.Expired)
	f.result(t, noAck, wf.Expired)
	f.idle(t, false)
	s, err := f.Stats(ctx, f.actor, f.target.ID)
	require.NoError(t, err)
	require.Zero(t, s.Count)
	require.Zero(t, s.Bytes)
}

func (f *fixture) changedPolicy(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	route := f.Registry[f.actor.Tenant]
	route.PolicyRevision++
	f.Registry[f.actor.Tenant] = route
	_, err := f.Lookup(ctx, f.actor.Tenant, f.target.ID, f.target.ActiveRevision)
	require.ErrorIs(t, err, biz.ErrState)
	c := biz.Change{Operation: biz.Enable, TargetID: f.target.ID, Expected: f.target.Revision}
	_, err = f.Change(f.user(t), f.actor, c)
	require.ErrorIs(t, err, biz.ErrState)
	c.Operation, c.Revision, c.CredentialVersion = biz.Activate, f.target.ActiveRevision, 1
	_, err = f.Change(f.user(t), f.actor, c)
	require.ErrorIs(t, err, biz.ErrTest)
	next := f.credential()
	f.change(t, biz.Change{Operation: biz.Stage, Revision: 1, Credential: next})
	f.change(t, biz.Change{Operation: biz.Create, Config: &f.destination, DisplayName: new("another")})
	_, err = f.Change(f.user(t), f.actor, biz.Change{
		Operation: biz.Stage, TargetID: f.target.ID, Expected: f.target.Revision, Revision: 1, Credential: next,
	})
	require.ErrorIs(t, err, biz.ErrEndpoint)
}
