//go:build integration

package sink

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func (f *fixture) action(t *testing.T, a wf.Dispatch) {
	t.Helper()
	require.NoError(t, f.tx(t.Context(), a.TenantID, func(_ context.Context, tx *gorm.DB) error {
		return tx.Table("rule_action").Create(map[string]any{
			"id": a.ActionID, "tenant_id": a.TenantID, "execution_id": a.ExecutionID, "request_id": idgen.NewString(),
			"node_id": "send", "kind": "SINK", "work_class": "external", "step_path": "send", "status": "WAITING",
			"deadline_at": a.Deadline, "material": []byte("encrypted"), "material_digest": testSecret(), "key_version": 1,
			"created_at": f.now(), "updated_at": f.now(),
		}).Error
	}))
}

func hashHex(b []byte) string {
	v := sha256.Sum256(b)
	return hex.EncodeToString(v[:])
}

func (f *fixture) approval(a wf.Dispatch) biz.Repair {
	return biz.Repair{
		ApprovalID: idgen.NewString(), Inspector: idgen.NewString(), Approver: idgen.NewString(),
		Tenant: a.TenantID, ActionID: a.ActionID, Stream: "SINK_north", StreamCreatedNS: f.Registry[a.TenantID].StreamCreatedNS,
		PublishSeq: int64(f.seq), RouteRevision: 1, PolicyRevision: 1, WireDigest: hashHex(f.published.Data),
		MissingDigest: hashHex([]byte("missing")), DLQDigest: hashHex([]byte("dlq")), PGDigest: hashHex([]byte("pg")),
		CheckedAtMS: f.now().UnixMilli(), ApprovedAtMS: f.now().UnixMilli(),
		ExpiresAtMS: f.now().Add(5 * time.Minute).UnixMilli(),
	}
}

func (f *fixture) publish(t *testing.T, want string) {
	t.Helper()
	_, status, err := f.PublishOne(t.Context(), f.actor.Tenant, "")
	require.NoError(t, err)
	require.Equal(t, want, status)
}

func (f *fixture) repair(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	a := f.freeze(t)
	f.action(t, a)
	f.publish(t, "ok")
	original := f.published
	p := f.pointer(a)
	p.Replay = 1
	require.ErrorIs(t, f.worker.Accept(ctx, p), biz.ErrDenied)
	require.Error(t, f.Repair(ctx, f.approval(a)), "未满一分钟不允许补发")
	f.clk.Advance(61 * time.Second)
	f.publish(t, "")
	approval := f.approval(a)
	f.badRepairs(t, approval)
	require.NoError(t, f.Repair(ctx, approval))
	require.NoError(t, f.Repair(ctx, approval), "同一审批重启后不可分配新编号")
	f.publishErr = context.DeadlineExceeded
	f.publish(t, "timeout")
	first := f.published
	require.Equal(t, a.ActionID, first.Header.Get(mq.HeaderID))
	require.Equal(t, a.ActionID+"-r1", first.Header.Get(mq.HeaderMsgID))
	require.Equal(t, "1", first.Header.Get(mq.HeaderReplay))
	require.Equal(t, original.Data, first.Data)
	require.Equal(t, original.Header.Get(mq.HeaderTime), first.Header.Get(mq.HeaderTime))
	p.Replay = 2
	require.ErrorIs(t, f.worker.Accept(ctx, p), biz.ErrDenied)
	p.Replay = 1
	require.NoError(t, f.worker.Accept(ctx, p))
	f.result(t, a, "")
	f.publishErr = nil
	f.clk.Advance(time.Minute)
	f.publish(t, "ok")
	require.Equal(t, first, f.published)
	require.NoError(t, f.worker.Accept(ctx, p))
	f.result(t, a, wf.Accepted)
	f.clk.Advance(61 * time.Second)
	require.Error(t, f.Repair(ctx, f.approval(a)), "已有接管证据不应补发")
	require.NoError(t, f.tx(ctx, a.TenantID, func(_ context.Context, tx *gorm.DB) error {
		var status string
		err := found(tx.Raw(`SELECT status FROM rule_replay WHERE tenant_id=? AND original_mid=?`,
			a.TenantID, a.ActionID).Scan(&status))
		require.Equal(t, "CONFIRMED", status)
		return err
	}))
}

func (f *fixture) badRepairs(t *testing.T, approval biz.Repair) {
	t.Helper()
	ctx := t.Context()
	for _, alter := range []func(*biz.Repair){
		func(a *biz.Repair) { a.Stream = "SINK_south" },
		func(a *biz.Repair) { a.StreamCreatedNS++ },
		func(a *biz.Repair) { a.Approver = a.Inspector },
		func(a *biz.Repair) { a.PublishSeq++ },
		func(a *biz.Repair) { a.RouteRevision++ },
		func(a *biz.Repair) { a.PGDigest = a.DLQDigest },
		func(a *biz.Repair) { a.DLQDigest = "" },
		func(a *biz.Repair) { a.ActionID = idgen.NewString() },
		func(a *biz.Repair) { a.WireDigest = hashHex(testSecret()) },
		func(a *biz.Repair) { a.ExpiresAtMS = a.CheckedAtMS - 1 },
		func(a *biz.Repair) { a.ApprovedAtMS++ },
	} {
		bad := approval
		alter(&bad)
		require.Error(t, f.Repair(ctx, bad))
	}
	f.errorAuth = biz.ErrDenied
	require.ErrorIs(t, f.Repair(ctx, approval), biz.ErrDenied)
	f.errorAuth = nil
	birth := f.StreamBirth
	f.StreamBirth = func(context.Context, string) (int64, error) { return 123, nil }
	require.ErrorIs(t, f.Repair(ctx, approval), biz.ErrUnverified)
	f.StreamBirth = birth
}
