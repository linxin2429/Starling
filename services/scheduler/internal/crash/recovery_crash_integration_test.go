//go:build integration

package crash_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

func (n *node) proof(t *testing.T, r *round, state biz.State, fire uuid.UUID) {
	t.Helper()
	got, err := n.calendar.GetTimer(t.Context(), r.key())
	require.NoError(t, err)
	require.Equal(t, r.key(), got.TimerKey)
	require.Equal(t, r.Spec.Version, got.Version)
	require.Equal(t, state, got.State)
	require.Equal(t, fire, got.FireID)
	if state == biz.Pending {
		require.Nil(t, got.EndedAt)
	} else {
		require.NotNil(t, got.EndedAt)
		require.True(t, r.Spec.FireAt.Equal(*got.EndedAt))
	}
	if state == biz.Canceled {
		require.Nil(t, got.FireAt)
		require.Nil(t, got.ScheduledAt)
		require.Empty(t, got.PayloadDigest)
		return
	}
	require.NotNil(t, got.FireAt)
	require.NotNil(t, got.ScheduledAt)
	require.True(t, r.Spec.FireAt.Equal(*got.FireAt))
	require.True(t, r.Now.Equal(*got.ScheduledAt))
	sum := sha256.Sum256(r.Spec.Payload)
	require.Equal(t, sum[:], got.PayloadDigest)
}

func (n *node) register(t *testing.T, spec biz.Spec, want biz.Outcome) uuid.UUID {
	t.Helper()
	res, err := n.calendar.Schedule(t.Context(), owner, []biz.Spec{spec})
	require.NoError(t, err)
	require.Len(t, res, 1)
	require.Equal(t, want, res[0].Outcome)
	require.Equal(t, spec.Version, res[0].CurrentVersion)
	return res[0].FireID
}

func (n *node) cancel(t *testing.T, spec biz.Spec, want biz.Outcome, version int64) {
	t.Helper()
	ref := biz.Ref{TenantID: spec.TenantID, Key: spec.Key, MaxVersion: &spec.Version}
	res, err := n.calendar.Cancel(t.Context(), owner, []biz.Ref{ref})
	require.NoError(t, err)
	require.Equal(t, []biz.Result{{Outcome: want, CurrentVersion: version}}, res)
}

// 直接投递与取消的补投递必须是同一条消息。用真实 outbox 租约发送，并等待发布事实入库。
func (n *node) relay(t *testing.T, id uuid.UUID, raw *jetstream.RawStreamMsg) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var header, body []byte
	db := n.pool.App.Conn(ctx)
	err := db.Raw(`SELECT headers,payload FROM mq_outbox WHERE id=? AND published_at IS NULL AND dead_at IS NULL`, id).
		Row().Scan(&header, &body)
	require.NoError(t, err)
	var h nats.Header
	require.NoError(t, json.Unmarshal(header, &h))
	require.Equal(t, raw.Header, h)
	require.Equal(t, raw.Data, body)
	var g errgroup.Group
	g.Go(func() error { return n.pool.Run(ctx) })
	defer func() { cancel(); require.NoError(t, g.Wait()) }()
	require.Eventually(t, func() bool {
		var count int
		err := db.Raw(`SELECT count(id) FROM mq_outbox WHERE id=? AND published_at IS NOT NULL AND dead_at IS NULL`, id).
			Row().Scan(&count)
		return err == nil && count == 1
	}, 8*time.Second, 50*time.Millisecond, "取消事务中的原身份补投未记回")
}

func (d delivery) message(t *testing.T, r *round, seq uint64, id uuid.UUID) *jetstream.RawStreamMsg {
	t.Helper()
	raw, err := d.stream.GetMsg(t.Context(), seq)
	require.NoError(t, err)
	require.Equal(t, seq, raw.Sequence)
	require.Equal(t, mq.TimerSubject(owner, r.Spec.Key.Kind), raw.Subject)
	for k, v := range map[string]string{
		mq.HeaderID: id.String(), mq.HeaderMsgID: id.String(), mq.HeaderTime: r.Spec.FireAt.Format(mq.TimeLayout),
		mq.HeaderTraceparent: r.Spec.TraceParent, mq.HeaderType: mq.CETypeTimerFired,
		mq.HeaderTenant: r.Spec.TenantID.String(), mq.HeaderSource: "/iot/scheduler",
	} {
		require.Equal(t, v, raw.Header.Get(k), k)
	}
	var ev eventv1.TimerFired
	require.NoError(t, proto.Unmarshal(raw.Data, &ev))
	require.Equal(t, id.String(), ev.GetFireId())
	require.Equal(t, owner, ev.GetOwner())
	require.Equal(t, r.Spec.TenantID.String(), ev.GetTenantId())
	require.Equal(t, r.Spec.Key.Kind, ev.GetKind())
	require.Equal(t, r.Spec.Key.Name, ev.GetKey())
	require.Equal(t, r.Spec.Version, ev.GetVersion())
	require.Equal(t, r.Spec.Payload, ev.GetPayload())
	require.Equal(t, r.Spec.FireAt, ev.GetFireTime().AsTime())
	require.Equal(t, r.Now, ev.GetScheduleTime().AsTime())
	return raw
}

func (d delivery) receive(t *testing.T, raw *jetstream.RawStreamMsg, attempts uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for i := uint64(1); i <= attempts; i++ {
		msg, err := d.consumer.Next(jetstream.FetchContext(ctx))
		require.NoError(t, err)
		meta, err := msg.Metadata()
		require.NoError(t, err)
		require.Equal(t, i, meta.NumDelivered)
		require.Equal(t, raw.Sequence, meta.Sequence.Stream)
		require.Equal(t, raw.Subject, msg.Subject())
		require.Equal(t, raw.Data, msg.Data())
		require.Equal(t, raw.Header, msg.Headers())
		if i == attempts {
			require.NoError(t, msg.DoubleAck(ctx))
		} else {
			require.NoError(t, msg.Nak())
		}
	}
	d.drained(t, raw.Sequence)
}

func (d delivery) drained(t *testing.T, seq uint64) {
	t.Helper()
	require.Eventually(t, func() bool {
		info, err := d.stream.Info(t.Context())
		if err != nil || info.State.Msgs != 0 || info.State.LastSeq != seq {
			return false
		}
		cursor, err := d.consumer.Info(t.Context())
		return err == nil && cursor.AckFloor.Stream == seq && cursor.NumPending == 0 && cursor.NumAckPending == 0
	}, 5*time.Second, 40*time.Millisecond, "到期流应只增加一个序号并全部确认")
}

// 取消覆盖第七代后，迟到标记和旧代取消不能把第八代改为已发或已取消。
func (n *node) checkNewer(t *testing.T, r *round, old evidence) {
	t.Helper()
	spec := r.Spec
	spec.Version++
	spec.FireAt = spec.FireAt.Add(time.Hour)
	fire := n.register(t, spec, biz.Replaced)
	require.NotEqual(t, old.FireID, fire)
	require.NotEqual(t, uuid.Nil, fire)
	n.cancel(t, r.Spec, biz.KeptNewer, spec.Version)
	refs := []biz.FiredRef{{ID: old.RowID, FireID: old.FireID}}
	marked, err := n.due.MarkFired(t.Context(), refs, n.clock.Now())
	require.NoError(t, err)
	require.Empty(t, marked)
	current, err := n.calendar.GetTimer(t.Context(), r.key())
	require.NoError(t, err)
	require.Equal(t, biz.Pending, current.State)
	require.Equal(t, spec.Version, current.Version)
	require.Equal(t, fire, current.FireID)
	require.NotNil(t, current.FireAt)
	require.True(t, spec.FireAt.Equal(*current.FireAt))
	n.cancel(t, spec, biz.CancelSucceeded, spec.Version)
}

func (d delivery) run(t *testing.T, r round) {
	t.Helper()
	ctx := t.Context()
	state, err := d.stream.Info(ctx)
	require.NoError(t, err)
	require.Zero(t, state.State.Msgs)
	seq := state.State.LastSeq + 1
	n := r.open(t, idgen.NewString())
	p := testutil.StartCrash(t, workerTest, r.Step, r)
	var old evidence
	if r.Step == canceled {
		p.Ready(t, &old)
		require.Equal(t, r.Original, old.Instance)
		require.Positive(t, old.Revision)
		require.Equal(t, 1, old.Published)
		n.clock.Advance(r.Spec.FireAt.Sub(r.Now))
		n.proof(t, &r, biz.Pending, old.FireID)
		n.cancel(t, r.Spec, biz.CancelSucceeded, r.Spec.Version)
		n.proof(t, &r, biz.Canceled, uuid.Nil)
		p.Resume(t, true)
		var after evidence
		p.Wait(t, &after)
		require.Equal(t, old, after, "旧投递者不能标记已被取消的行")
	} else {
		p.Wait(t, &old)
	}
	p.Kill(t)
	require.Equal(t, r.Original, old.Instance)
	require.NotEqual(t, uuid.Nil, old.FireID)
	require.Zero(t, old.Duplicates)
	require.Zero(t, old.Marked)

	switch r.Step {
	case registered:
		n.proof(t, &r, biz.Pending, old.FireID)
		require.Equal(t, old.FireID, n.register(t, r.Spec, biz.Unchanged))
		d.drained(t, seq-1)
		n.clock.Advance(r.Spec.FireAt.Sub(r.Now))
	case published:
		require.Positive(t, old.Revision)
		require.Equal(t, 1, old.Published)
		n.clock.Advance(r.Spec.FireAt.Sub(r.Now))
		n.proof(t, &r, biz.Pending, old.FireID)
		// 主动确认并移除到期信号，模拟登记方丢失提示。恢复只允许原身份得到重复 PubAck。
		d.receive(t, d.message(t, &r, seq, old.FireID), 1)
	case canceled:
		n.proof(t, &r, biz.Canceled, uuid.Nil)
		n.relay(t, old.FireID, d.message(t, &r, seq, old.FireID))
	}
	takeover := n.sweep(t, &r, "")
	require.NotEqual(t, old.Instance, takeover.Instance)
	require.Greater(t, takeover.Revision, old.Revision)
	if r.Step == canceled {
		require.Zero(t, takeover.Published)
		require.Zero(t, takeover.Marked)
		n.proof(t, &r, biz.Canceled, uuid.Nil)
	} else {
		require.Equal(t, 1, takeover.Published)
		require.Equal(t, 1, takeover.Marked)
		require.Equal(t, old.FireID, takeover.FireID)
		n.proof(t, &r, biz.Fired, old.FireID)
	}
	if r.Step == published {
		require.Equal(t, 1, takeover.Duplicates)
		require.Equal(t, old.RowID, takeover.RowID)
	} else {
		require.Zero(t, takeover.Duplicates)
		d.receive(t, d.message(t, &r, seq, old.FireID), 2)
	}
	require.Equal(t, uuid.Nil, n.register(t, r.Spec, biz.Superseded))
	if r.Step == canceled {
		n.checkNewer(t, &r, old)
	}
	require.Zero(t, n.sweep(t, &r, "").Published)
	d.drained(t, seq)
	var supplements int
	require.NoError(t, n.pool.App.Conn(ctx).Raw("SELECT count(id) FROM mq_outbox").Row().Scan(&supplements))
	if r.Step == canceled {
		require.Equal(t, 1, supplements)
	} else {
		require.Zero(t, supplements)
	}
	n.clock.Advance(biz.Retention + time.Microsecond)
	_, err = n.calendar.GetTimer(ctx, r.key())
	require.True(t, errorx.IsReason(err, errorx.ReasonNotFound), "超过保留期不能返回可补偿证据")
	t.Logf("分片租约 %d → %d，接管副本 %s，原 fire_id %s，流末序号 %d，补投记录 %d",
		old.Revision, takeover.Revision, takeover.Instance, old.FireID, seq, supplements)
}

// TestTimerCrash 在三个实际窗口各中断三次，逐轮以新的租户、业务键、数据库和副本身份复核。
func TestTimerCrash(t *testing.T) {
	d := inbox(t)
	for _, point := range []string{registered, published, canceled} {
		for i := 1; i <= 3; i++ {
			t.Run(fmt.Sprintf("%s/%d", point, i), func(t *testing.T) { d.run(t, newRound(t, point)) })
		}
	}
}
