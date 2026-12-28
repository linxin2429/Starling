//go:build integration

package data_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/data"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

func sha(body []byte) string {
	d := sha256.Sum256(body)
	return hex.EncodeToString(d[:])
}

func approved(t *testing.T, js jetstream.JetStream, f *testutil.Fixture, r *data.Repository) (biz.Repair, *nats.Msg) {
	t.Helper()
	ctx := t.Context()
	now := f.Clock.Now()
	a := biz.Repair{
		ApprovalID: idgen.NewString(), Inspector: idgen.NewString(), Approver: idgen.NewString(), Tenant: f.User.TenantID,
		CheckedAtMS: now.UnixMilli(), ApprovedAtMS: now.UnixMilli(), ExpiresAtMS: now.Add(10 * time.Minute).UnixMilli(),
		MissingDigest: sha([]byte("缺口证据")), PGDigest: sha([]byte("核对目标持久记录")), DLQDigest: sha([]byte("死信复核")),
		RouteID: f.RouteID, RouteRevision: 1, Stream: mq.StreamNotify,
	}
	m := new(nats.Msg)
	var h []byte
	err := r.InTx(ctx, a.Tenant, func(ctx context.Context) error {
		return r.App.Conn(ctx).Raw(`SELECT n.id,n.action_id,n.outbox_id,m.subject,m.headers,m.payload FROM alarm_notification n
    JOIN mq_outbox m ON m.id=n.outbox_id AND n.tenant_id=m.tenant_id WHERE n.tenant_id=?`, a.Tenant).
			Row().Scan(&a.NotificationID, &a.ActionID, &a.OriginalMid, &m.Subject, &h, &m.Data)
	})
	testutil.OK(t, err)
	require.NoError(t, biz.Restore(h, &m.Header))
	a.WireDigest = sha(m.Data)
	ack, err := js.PublishMsg(ctx, m)
	require.NoError(t, err)
	require.Equal(t, uint64(1), ack.Sequence)
	a.PublishSeq = 1
	stream, err := js.Stream(ctx, mq.StreamNotify)
	require.NoError(t, err)
	a.StreamCreatedNS = stream.CachedInfo().Created.UnixNano()
	require.NoError(t, a.Validate())
	require.ErrorIs(t, data.MissingMessage(ctx, js, a), biz.ErrDenied)
	require.NoError(t, stream.DeleteMsg(ctx, ack.Sequence))
	require.NoError(t, data.MissingMessage(ctx, js, a))
	return a, m
}

func testRepair(t *testing.T, pg *pkgtest.Postgres) {
	for _, mode := range []string{"published", "accepted", "receipt", "expired"} {
		t.Run(mode, func(t *testing.T) { testRepairOutcome(t, pg, mode) })
	}
}

func testRepairOutcome(t *testing.T, pg *pkgtest.Postgres, mode string) {
	f, r := setup(t, pg)
	p := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
	f.Apply(t, f.Signal(p, 1, biz.Raise))
	f.Drain(t)
	ctx := t.Context()
	conn, err := nats.Connect(mqtest.StartNATS(t))
	require.NoError(t, err)
	defer conn.Close()
	js, err := jetstream.New(conn)
	require.NoError(t, err)
	require.NoError(t, mq.EnsureStreams(ctx, js, mq.NotifyStream(mq.StreamOptions{})))
	approval, m := approved(t, js, f, r)
	processor := &data.Repairs{
		Repo: r, Engine: f.Engine, Approvals: []biz.Repair{approval},
		Missing: func(ctx context.Context, a biz.Repair) error { return data.MissingMessage(ctx, js, a) },
	}
	f.Engine.Repairs = processor
	f.ReceiptError = biz.ErrNotFound
	require.ErrorIs(t, processor.Admit(ctx, approval.ApprovalID), biz.ErrNotFound)
	err = r.InTx(ctx, p.TenantID, func(ctx context.Context) error {
		return r.App.Conn(ctx).Exec(`UPDATE mq_outbox SET published_at=? WHERE tenant_id=? AND id=?`,
			f.Clock.Now(), p.TenantID, approval.OriginalMid).Error
	})
	testutil.OK(t, err)
	checkEvidenceGaps(t, processor, approval, f)
	processor.Approvals[0].WireDigest = sha([]byte("错误原文"))
	require.ErrorIs(t, processor.Admit(ctx, approval.ApprovalID), biz.ErrHistory)
	processor.Approvals[0] = approval
	require.NoError(t, processor.Admit(ctx, approval.ApprovalID))
	require.NoError(t, processor.Admit(ctx, approval.ApprovalID))
	if mode != "published" {
		checkReplaySettlement(t, processor, approval, f, mode)
		return
	}
	processor.Publish = func(ctx context.Context, msgs []*nats.Msg) []mq.PublishResult {
		require.Len(t, msgs, 1)
		replay := msgs[0]
		require.Equal(t, m.Subject, replay.Subject)
		require.Equal(t, m.Data, replay.Data)
		require.Equal(t, approval.OriginalMid, replay.Header.Get(mq.HeaderID))
		require.Equal(t, approval.OriginalMid+"-r1", replay.Header.Get(mq.HeaderMsgID))
		require.Equal(t, "1", replay.Header.Get(mq.HeaderReplay))
		ack, err := js.PublishMsg(ctx, replay)
		require.NoError(t, err)
		if !ack.Duplicate {
			return []mq.PublishResult{{Err: context.DeadlineExceeded}}
		}
		return []mq.PublishResult{{ID: uuid.MustParse(approval.OriginalMid), Ack: mq.PubAck{Stream: ack.Stream, Sequence: ack.Sequence}}}
	}
	work, err := f.Engine.Claim(ctx)
	testutil.OK(t, err)
	require.Len(t, work, 1)
	require.ErrorIs(t, f.Engine.Process(ctx, work[0]), context.DeadlineExceeded)
	f.Clock.Advance(2 * time.Second)
	f.Drain(t)
	assertRepaired(t, r, approval)
	require.NoError(t, processor.Admit(ctx, approval.ApprovalID))
}

func assertRepaired(t *testing.T, r *data.Repository, a biz.Repair) {
	t.Helper()
	err := r.InTx(t.Context(), a.Tenant, func(ctx context.Context) error {
		var count, seq int64
		var state string
		err := r.App.Conn(ctx).Raw(`SELECT count(id),max(pub_seq),max(state) FROM alarm_replay
   WHERE tenant_id=? AND original_mid=?`, a.Tenant, a.OriginalMid).Row().Scan(&count, &seq, &state)
		if err != nil {
			return err
		}
		require.Equal(t, int64(1), count)
		require.Equal(t, int64(2), seq)
		require.Equal(t, "DONE", state)
		return nil
	})
	testutil.OK(t, err)
}

func checkEvidenceGaps(t *testing.T, p *data.Repairs, a biz.Repair, f *testutil.Fixture) {
	t.Helper()
	ctx := t.Context()
	reject := func(v biz.Repair, want error) {
		p.Approvals[0] = v
		require.ErrorIs(t, p.Admit(ctx, v.ApprovalID), want)
	}
	require.ErrorIs(t, p.Admit(ctx, idgen.NewString()), biz.ErrDenied)
	v := a
	v.StreamCreatedNS++
	reject(v, biz.ErrDenied)
	v = a
	v.ActionID = idgen.NewString()
	reject(v, biz.ErrDenied)
	v = a
	v.NotificationID = idgen.NewString()
	reject(v, biz.ErrNotFound)
	f.ReceiptError = biz.ErrUnavailable
	reject(a, biz.ErrUnavailable)
	f.ReceiptError = biz.ErrNotFound
	f.Revoked = true
	reject(a, biz.ErrDenied)
	f.Revoked = false
}

func checkReplaySettlement(t *testing.T, p *data.Repairs, a biz.Repair, f *testutil.Fixture, mode string) {
	t.Helper()
	ctx, r := t.Context(), p.Repo
	p.Publish = func(context.Context, []*nats.Msg) []mq.PublishResult {
		t.Fatal("已确认接管、等待授权或过期的意图不得重发")
		return nil
	}
	p.Approvals[0].WireDigest = sha([]byte("同审批号被替换"))
	require.ErrorIs(t, p.Admit(ctx, a.ApprovalID), biz.ErrConflict)
	p.Approvals[0] = a
	p.Approvals[0].ApprovalID = idgen.NewString()
	require.ErrorIs(t, p.Admit(ctx, p.Approvals[0].ApprovalID), biz.ErrConflict)
	items, err := f.Engine.Claim(ctx)
	testutil.OK(t, err)
	require.Len(t, items, 1)
	w := items[0]
	delay, err := p.RepairNotification(ctx, w)
	testutil.OK(t, err)
	require.Equal(t, f.Clock.Now().Add(30*time.Second), delay)
	p.Approvals[0] = a
	old := w
	old.Generation--
	_, err = p.RepairNotification(ctx, old)
	require.ErrorIs(t, err, biz.ErrConflict)
	expected := "RESOLVED"
	switch mode {
	case "accepted":
		f.ReceiptError = nil
	case "receipt":
		f.ReceiptError = nil
		var n biz.Notification
		err := r.InTx(ctx, a.Tenant, func(ctx context.Context) error {
			var err error
			n, err = r.Notification(ctx, a.NotificationID, biz.Unlocked)
			return err
		})
		testutil.OK(t, err)
		rec, err := f.Receipt(ctx, n, "")
		testutil.OK(t, err)
		testutil.OK(t, f.Engine.Delivery(ctx, a.Tenant, rec))
		f.ReceiptError = biz.ErrUnavailable
		p.Missing = func(context.Context, biz.Repair) error { return biz.ErrUnavailable }
	case "expired":
		p.Approvals = nil
		f.Clock.Advance(11 * time.Minute)
		w = nextRepair(t, f)
		expected = "EXPIRED"
	}
	testutil.OK(t, f.Engine.Process(ctx, w))
	var state string
	err = r.InTx(ctx, a.Tenant, func(ctx context.Context) error {
		return r.App.Conn(ctx).Raw("SELECT state FROM alarm_replay WHERE tenant_id=? AND approval_id=?",
			a.Tenant, a.ApprovalID).Row().Scan(&state)
	})
	testutil.OK(t, err)
	require.Equal(t, expected, state)
}

func nextRepair(t *testing.T, f *testutil.Fixture) biz.Work {
	t.Helper()
	work, err := f.Engine.Claim(t.Context())
	testutil.OK(t, err)
	for i := range work {
		if work[i].Kind == biz.RepairTask {
			return work[i]
		}
	}
	t.Fatal("缺少补偿任务")
	return biz.Work{}
}
