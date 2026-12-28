//go:build integration

package sink

import (
	"context"
	"crypto/sha256"
	"os"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/testutil"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

const (
	noPermit = "before_permit"
	noBytes  = "before_write"
	noReport = "before_report"
	noReply  = "reply_lost"
)

type crashInput struct {
	Tenant, Point    string
	Clock            time.Time
	Worker, Receiver crashLogin
	Registry         biz.Registry
}

type crashProof struct {
	PID    int
	Lease  biz.Lease
	Report biz.Outcome
}

// 首副本只持出站组的受限账号，授权由父进程的 eval 验证并经匿名管道发回。
type crashHook struct {
	*Work
	t     *testing.T
	point string
	lease biz.Lease
}

func (h *crashHook) stop(point string, o biz.Outcome) {
	testutil.CrashPoint(point, crashProof{PID: os.Getpid(), Lease: h.lease, Report: o})
}

func (h *crashHook) Permit(_ context.Context, l biz.Lease) (*biz.Material, error) {
	h.lease = l
	if h.point == noPermit {
		h.stop(noPermit, biz.Outcome{})
	}
	testutil.CrashReady(l)
	material := testutil.CrashResume[biz.Material](h.t)
	return &material, nil
}

func (h *crashHook) Start(ctx context.Context, l biz.Lease, until time.Time) error {
	if err := h.Work.Start(ctx, l, until); err != nil {
		return err
	}
	// 另测已提交 SENDING，连一字节都未写出的窗口，副本不能据此猜测可重发。
	if h.point == noBytes {
		h.stop(noBytes, biz.Outcome{})
	}
	return nil
}

func (h *crashHook) Settle(ctx context.Context, l biz.Lease, o biz.Outcome) error {
	if h.point == noReport && o.Kind == biz.Confirmed {
		h.stop(noReport, o)
	}
	return h.Work.Settle(ctx, l, o)
}

func TestSinkCrashChild(t *testing.T) {
	in := testutil.CrashInput[crashInput](t)
	clk := clock.NewFake(in.Clock)
	cfg := db.DefaultConfig("rule-sink")
	cfg.DSN, cfg.Password = in.Worker.DSN, in.Worker.Password
	pool, err := db.Open(t.Context(), cfg, db.WithClock(clk))
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	allow := func(tenant string) bool { return tenant == in.Tenant }
	work := &Work{DB: pool, Clock: clk, Registry: in.Registry, External: allow}
	hook := &crashHook{Work: work, t: t, point: in.Point}
	receiver := in.Receiver.receiver(t)
	if in.Point == noReply {
		receiver.afterCommit = func() { hook.stop(noReply, biz.Outcome{}) }
	}
	replica := biz.Worker{
		Store: hook, Permits: hook, Adapter: receiver, Registry: in.Registry, Clock: clk, External: allow,
	}
	_, err = replica.Step(t.Context(), in.Tenant, false)
	require.NoError(t, err)
	t.Fatal("首副本未到达预期断点")
}

func TestSinkCrash(t *testing.T) {
	clk := clock.NewFake(time.Date(2026, time.December, 31, 23, 59, 59, 0, time.UTC))
	pools, north, south := fixtureDB(t, clk)
	d := pools.Database
	worker := crashLogin{strings.Replace(d.AppDSN, d.AppRole(), "rule_sink_north", 1), d.Password}
	terminal := crashTerminal(t)
	for _, point := range []string{noPermit, noBytes, noReport, noReply} {
		for range 3 {
			t.Run(point, func(t *testing.T) {
				protocol := biz.Webhook
				if point == noReply {
					protocol = biz.Redis
				}
				f := newFixture(t, pools.App, north, south, protocol, false)
				f.create(t)
				f.approve(t)
				f.clk.Advance(time.Second)
				action := f.ready(t)
				run := crashRound{fixture: f, action: action, point: point, terminal: terminal.receiver(t)}
				run.interrupt(t, worker, terminal)
				run.takeover(t)
			})
		}
	}
}

type crashRound struct {
	*fixture
	action   wf.Dispatch
	point    string
	terminal *crashReceiver
	proof    crashProof
	digest   []byte
}

func (r *crashRound) permitClient() Client { return Client{Rule: authorityClient{store: r.Store}} }

func (r *crashRound) read(t *testing.T) *biz.Delivery {
	t.Helper()
	d, err := r.GetDelivery(t.Context(), r.actor, r.target.ID, r.proof.Lease.WorkID)
	require.NoError(t, err)
	return d
}

func (r *crashRound) interrupt(t *testing.T, worker, terminal crashLogin) {
	t.Helper()
	a := &r.action
	require.NoError(t, r.tx(t.Context(), a.TenantID, func(_ context.Context, tx *gorm.DB) error {
		return tx.Raw(`SELECT payload_digest FROM rule_sink_dispatch
            WHERE tenant_id=? AND action_id=? AND id=? AND publish_seq>0 AND handoff_at IS NOT NULL`,
			a.TenantID, a.ActionID, a.DispatchID).Row().Scan(&r.digest)
	}))
	require.Len(t, r.digest, 32)
	in := crashInput{Tenant: a.TenantID, Point: r.point, Clock: r.now(), Worker: worker, Receiver: terminal, Registry: r.Registry}
	p := testutil.StartCrash(t, "TestSinkCrashChild", r.point, in)
	var authorized biz.Lease
	if r.point != noPermit {
		p.Ready(t, &authorized)
		require.Equal(t, a.ActionID, authorized.ActionID)
		material, err := r.permitClient().Permit(t.Context(), authorized)
		require.NoError(t, err)
		require.Equal(t, r.digest, material.Digest[:])
		p.Resume(t, material)
		material.Clear()
	}
	p.Wait(t, &r.proof)
	require.Positive(t, r.proof.PID)
	require.NotEqual(t, os.Getpid(), r.proof.PID)
	l := r.proof.Lease
	require.Equal(t, a.ActionID, l.ActionID)
	require.Equal(t, a.TenantID, l.TenantID)
	require.Equal(t, biz.Send, l.Purpose)
	if r.point != noPermit {
		require.Equal(t, authorized, l)
	}
	d := r.read(t)
	require.Len(t, d.Attempts, 1)
	attempt := d.Attempts[0]
	require.Equal(t, l.AttemptID, attempt.ID)
	require.Zero(t, attempt.Finished)
	if r.point == noPermit {
		require.Equal(t, biz.Claimed, d.State)
		require.Zero(t, d.Writes)
		require.Zero(t, attempt.Authorized)
		require.Zero(t, attempt.Started)
	} else {
		require.Equal(t, biz.Sending, d.State)
		require.Equal(t, int32(1), d.Writes)
		require.NotZero(t, attempt.Authorized)
		require.NotZero(t, attempt.Started)
	}
	if r.point == noReport {
		require.Equal(t, biz.Confirmed, r.proof.Report.Kind)
		require.Equal(t, sha256.Sum256(r.digest), r.proof.Report.Evidence)
	} else {
		require.Zero(t, r.proof.Report)
	}
	r.terminal.check(t, a, r.digest, r.priorWrites(), 0)
	p.Kill(t)
	require.Equal(t, d, r.read(t), "进程退出前后的持久状态不应变化")
	t.Logf("断点 %s，退出 PID %d，接管 PID %d，动作 %s，租约 %s，首副本状态 %s",
		r.point, r.proof.PID, os.Getpid(), a.ActionID, l.AttemptID, d.State)
}

func (r *crashRound) priorWrites() int {
	if r.point == noReport || r.point == noReply {
		return 1
	}
	return 0
}

func (r *crashRound) takeover(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	l := r.proof.Lease
	second := biz.Worker{
		Store: &r.worker, Permits: r.permitClient(), Adapter: r.terminal, Registry: r.Registry, Clock: r.clk, External: r.External,
	}
	// 首副本结束并不等于租约失效。即使本地伪造未过期许可，原尝试也不能开始第二次发送。
	active := r.read(t)
	require.Error(t, r.worker.Start(ctx, l, r.now().Add(time.Second)))
	r.clk.Advance(biz.LeasePeriod - time.Microsecond)
	r.idle(t, false)
	require.Equal(t, active, r.read(t))
	r.clk.Advance(time.Microsecond)
	r.idle(t, false) // 在精确失效时刻先收尾失租，下一轮才可能领到新尝试。
	d := r.read(t)
	require.Len(t, d.Attempts, 1)
	require.Equal(t, "LEASE_LOST", d.Attempts[0].Reason)
	require.NotZero(t, d.Attempts[0].Finished)
	require.Equal(t, r.point != noPermit, d.Unresolved)
	if r.point == noPermit {
		require.Equal(t, biz.Deferred, d.Attempts[0].Outcome)
		require.Equal(t, biz.RetryWait, d.State)
	} else {
		require.Equal(t, biz.Ambiguous, d.Attempts[0].Outcome)
	}
	if r.point == noReply {
		require.Equal(t, biz.Verifying, d.State)
	}
	_, err := r.permitClient().Permit(ctx, l)
	require.Error(t, err)
	require.Error(t, r.worker.Start(ctx, l, r.now().Add(time.Second)))
	require.NoError(t, r.worker.Accept(ctx, r.pointer(r.action)))
	r.terminal.check(t, &r.action, r.digest, r.priorWrites(), 0)

	if r.point == noPermit || r.point == noReply {
		r.clk.Advance(time.Second)
		worked, err := second.Step(ctx, l.TenantID, false)
		require.NoError(t, err)
		require.True(t, worked)
		r.success(t)
	} else {
		require.Equal(t, biz.Unknown, d.State)
		result := r.result(t, r.action, wf.Unknown)
		require.False(t, result.Retryable)
		require.ErrorIs(t, r.Retry(ctx, l.TenantID, l.ActionID, uuid.NewV4().String()), biz.ErrState)
	}
	r.late(t)
	r.account(t, &second)
}

func (r *crashRound) success(t *testing.T) {
	t.Helper()
	d := r.read(t)
	require.Equal(t, biz.Succeeded, d.State)
	require.False(t, d.Unresolved)
	require.Len(t, d.Attempts, 2)
	next := d.Attempts[0]
	require.Equal(t, biz.Confirmed, next.Outcome)
	proof := sha256.Sum256(r.digest)
	require.Equal(t, proof[:], next.Evidence)
	require.Equal(t, r.proof.Lease.Generation+1, next.Generation)
	require.NotEqual(t, r.proof.Lease.AttemptID, next.ID)
	require.NotZero(t, next.Authorized)
	require.NotZero(t, next.Started)
	require.NotZero(t, next.Finished)
	require.Equal(t, int32(1), d.Writes)
	if r.point == noReply {
		require.Equal(t, biz.Query, next.Purpose)
		require.Equal(t, int32(1), d.Queries)
	} else {
		require.Equal(t, biz.Send, next.Purpose)
		require.Zero(t, d.Queries)
	}
	require.Equal(t, d.ID, r.result(t, r.action, wf.Succeeded).DownstreamID)
}

func (r *crashRound) late(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	l := r.proof.Lease
	before := r.read(t)
	o := r.proof.Report
	if o.Kind == "" {
		// 构造与新结果相反的旧代回执，验证它只能补证，不能改当前记录。
		o = biz.Result(biz.Rejected, "LATE", []byte(l.AttemptID))
	}
	require.ErrorIs(t, r.worker.Settle(ctx, l, o), biz.ErrConflict)
	require.ErrorIs(t, r.worker.Settle(ctx, l, biz.Result(biz.Ambiguous, "DUPLICATE", nil)), biz.ErrConflict)
	require.Equal(t, before, r.read(t))
	var seen bool
	var kind string
	var evidence []byte
	require.NoError(t, r.tx(ctx, l.TenantID, func(_ context.Context, tx *gorm.DB) error {
		return tx.Raw(`SELECT late_at IS NOT NULL,COALESCE(late_outcome,''),late_digest
            FROM rule_delivery_attempt WHERE tenant_id=? AND delivery_id=? AND id=? AND created_at=?`,
			l.TenantID, l.WorkID, l.AttemptID, l.Created).Row().Scan(&seen, &kind, &evidence)
	}))
	if r.point == noPermit {
		require.False(t, seen)
		require.Empty(t, kind)
		require.Empty(t, evidence)
		return
	}
	require.True(t, seen)
	require.Equal(t, o.Kind, kind)
	require.Equal(t, o.Evidence[:], evidence)
}

func (r *crashRound) account(t *testing.T, replica *biz.Worker) {
	t.Helper()
	ctx := t.Context()
	a := &r.action
	before := r.read(t)
	require.NoError(t, r.worker.Accept(ctx, r.pointer(*a)))
	for _, delay := range []time.Duration{time.Second, time.Minute, 2 * time.Hour} {
		r.clk.Advance(delay)
		worked, err := replica.Step(ctx, a.TenantID, false)
		require.NoError(t, err)
		require.False(t, worked)
	}
	require.Equal(t, before, r.read(t))
	var accepted, confirmed, deliveries int
	require.NoError(t, r.tx(ctx, a.TenantID, func(_ context.Context, tx *gorm.DB) error {
		return tx.Raw(`SELECT count(*) FILTER (WHERE consumer='rule-sink-north'),
            count(*) FILTER (WHERE consumer='rule-sink-confirmed'),
            (SELECT count(*) FROM rule_delivery WHERE tenant_id=? AND action_id=?)
            FROM mq_inbox WHERE mid=?`, a.TenantID, a.ActionID, a.ActionID).Row().Scan(&accepted, &confirmed, &deliveries)
	}))
	require.Equal(t, 1, accepted)
	require.Equal(t, 1, deliveries)
	stats, err := r.Stats(ctx, r.actor, r.target.ID)
	require.NoError(t, err)
	sends, queries := r.priorWrites(), 0
	if before.State == biz.Succeeded {
		require.Equal(t, 1, confirmed)
		require.Zero(t, stats.Count)
		require.Zero(t, stats.Bytes)
		sends, queries = 1, int(before.Queries)
	} else {
		require.Zero(t, confirmed)
		require.EqualValues(t, 1, stats.Count)
		require.Positive(t, stats.Bytes)
		require.Len(t, before.Attempts, 1)
		require.Equal(t, int32(1), before.Writes)
	}
	r.terminal.check(t, a, r.digest, sends, queries)
	t.Logf("动作 %s，接管后 %s，写入请求 %d，查证 %d，生效 %d，确认 %d，尝试 %d",
		a.ActionID, before.State, sends, queries, min(sends, 1), confirmed, len(before.Attempts))
}
