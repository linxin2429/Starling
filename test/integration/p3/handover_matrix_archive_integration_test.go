//go:build integration

package p3

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

// TestHandoverMatrixArchive 验证真实告警已接收后，RULE_EXEC 原件自然过期、审批补发与独立权威核销。
func TestHandoverMatrixArchive(t *testing.T) {
	m := startArchiveMatrix(t)
	c := signalCase{
		source: "pki", kind: eventv1.SecuritySample_KIND_CERT_EXPIRING,
		scope: eventv1.SecuritySample_SCOPE_LEAF, subject: idgen.NewString(),
	}
	m.publishPolicy(t, &c)
	// 普通订阅只观察传输，不参与 WorkQueue 的消费和确认。
	observed, err := m.bus.NATS().SubscribeSync(mq.RuleExecFilter())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, observed.Unsubscribe()) })
	require.NoError(t, m.bus.Flush(t.Context()))
	at := m.now.Now().UTC().Truncate(time.Minute).Add(2 * time.Minute)
	m.now.offset.Add(int64(3 * time.Minute))
	m.send(t, m.tenant, &c, signalObservation{end: at, value: 30 * 86400})
	names := m.check(t, []signalCase{c}, alarmv1.AlarmState_ALARM_STATE_FIRING, nil)
	first, err := observed.NextMsg(15 * time.Second)
	require.NoError(t, err)
	r := m.original(t, first)
	m.effects(t, &r)
	m.expireOriginal(t, &r)
	m.awaitUnknown(t, &r)
	m.startWriter(t)
	m.verifyData(t, &r, datav1.ArchiveStatus_ARCHIVE_STATUS_MISSING)
	m.awaitMissing(t, &r)
	m.replayed(t, &r, observed, first)
	m.verifyData(t, &r, datav1.ArchiveStatus_ARCHIVE_STATUS_MATCH)
	m.verifyData(t, &r, datav1.ArchiveStatus_ARCHIVE_STATUS_CONFLICT)
	m.finish(t, &r)
	m.effects(t, &r)
	t.Log("复核 MISSING 后原键补发一次，权威摘要 MATCH 后核销。告警及原动作尝试仍各一次")
	require.Equal(t, names, m.check(t, []signalCase{c}, alarmv1.AlarmState_ALARM_STATE_FIRING, nil))
}

// 只缩短本例独立空集群中的 RULE_EXEC。先记录原文和发布确认，恢复正常保留后启动 writer。
// 等待实际 MaxAge 过期期间不能推进业务时钟，不能以主动删除、消费 ACK 或重建流代替。
func (m *archiveMatrix) expireOriginal(t *testing.T, r *archiveEvidence) {
	t.Helper()
	ctx := t.Context()
	js := m.bus.JetStream()
	s, err := js.Stream(ctx, mq.StreamRuleExec)
	require.NoError(t, err)
	original := s.CachedInfo()
	require.Equal(t, r.Epoch, original.Created.UnixNano())
	require.Equal(t, uint64(1), original.State.Msgs)
	require.Equal(t, uint64(r.Sequence), original.State.LastSeq)
	msg, err := s.GetMsg(ctx, original.State.LastSeq)
	require.NoError(t, err)
	require.Equal(t, r.Body, msg.Data)
	require.Equal(t, r.ID, msg.Header.Get(mq.HeaderID))
	consumer, err := s.Consumer(ctx, matrixArchiveWriter)
	require.NoError(t, err)
	prior := consumer.CachedInfo()
	require.Zero(t, prior.Delivered.Consumer)
	require.Zero(t, prior.AckFloor.Consumer)
	cfg := original.Config
	cfg.MaxAge, cfg.Duplicates = 5*time.Second, time.Second
	stream, err := js.UpdateStream(ctx, cfg)
	require.NoError(t, err)
	require.Equal(t, cfg.MaxAge, stream.CachedInfo().Config.MaxAge)
	require.EventuallyWithT(t, func(x *assert.CollectT) {
		info, err := stream.Info(ctx)
		require.NoError(x, err)
		require.Zero(x, info.State.Msgs)
		require.Equal(x, original.State.LastSeq, info.State.LastSeq)
		require.GreaterOrEqual(x, clock.Real().Since(msg.Time), cfg.MaxAge)
		_, err = stream.GetMsg(ctx, msg.Sequence)
		require.ErrorIs(x, err, jetstream.ErrMsgNotFound)
	}, 20*time.Second, 100*time.Millisecond)
	after, err := consumer.Info(ctx)
	require.NoError(t, err)
	require.Equal(t, prior.Created, after.Created)
	require.Zero(t, after.Delivered.Consumer)
	require.Zero(t, after.AckFloor.Consumer)
	s, err = js.UpdateStream(ctx, original.Config)
	require.NoError(t, err)
	require.Equal(t, r.Epoch, s.CachedInfo().Created.UnixNano())
	require.Equal(t, original.Config.MaxAge, s.CachedInfo().Config.MaxAge)
	t.Logf("原始发布已确认，独立流自然过期。seq=%d age=%v digest=%s", r.Sequence, cfg.MaxAge, r.WireDigest[:12])
}

// 独立空库的归档表尚未由 schema leader 建立，权威查询不可完整执行。
// 此时必须保留原件，即便 NATS 中已经没有该消息，也不能当成 MISSING。
func (m *archiveMatrix) awaitUnknown(t *testing.T, r *archiveEvidence) {
	t.Helper()
	m.now.offset.Add(int64(75 * time.Second))
	m.awaitPending(t, r, `p.status='UNKNOWN' AND p.checks>=1 AND p.replay_no=0
	AND p.payload IS NOT NULL AND p.headers IS NOT NULL AND p.wire_digest=? AND p.record_bytes>0
	AND p.checked_at>=p.published_at+INTERVAL '60 seconds'`, r.WireDigest)
	require.Zero(t, signalCount(t, m.rules, m.tenant, "SELECT count(id) FROM rule_replay WHERE tenant_id=?"))
	t.Log("归档读取不可用时保留原始待核销材料，补发次数为零")
}

func (m *archiveMatrix) awaitMissing(t *testing.T, r *archiveEvidence) {
	t.Helper()
	m.now.offset.Add(int64(75 * time.Second))
	m.awaitPending(t, r, `p.status='MISSING' AND p.checks>=2 AND p.replay_no=0 AND p.payload IS NOT NULL
	AND p.wire_digest=? AND p.published_at=? AND p.stream_epoch=? AND p.stream_sequence=?
	AND p.checked_at>=p.published_at+INTERVAL '60 seconds'`, r.WireDigest, r.PublishedAt, r.Epoch, r.Sequence)
	require.Zero(t, signalCount(t, m.rules, m.tenant, "SELECT count(id) FROM rule_replay WHERE tenant_id=?"))
	c, err := m.bus.JetStream().Consumer(t.Context(), mq.StreamRuleExec, matrixArchiveWriter)
	require.NoError(t, err)
	require.EventuallyWithT(t, func(x *assert.CollectT) {
		info, err := c.Info(t.Context())
		require.NoError(x, err)
		require.Positive(x, info.NumWaiting)
		require.Zero(x, info.NumPending)
		require.Zero(x, info.NumAckPending)
	}, 20*time.Second, 100*time.Millisecond)
}

func (m *archiveMatrix) replayed(t *testing.T, r *archiveEvidence, observed *nats.Subscription, first *nats.Msg) {
	t.Helper()
	m.now.offset.Add(int64(11 * time.Minute))
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	replay, err := observed.NextMsgWithContext(ctx)
	require.NoError(t, err)
	require.Equal(t, first.Subject, replay.Subject)
	require.Equal(t, first.Data, replay.Data)
	for _, key := range []string{mq.HeaderTime, mq.HeaderTenant, mq.HeaderID, mq.HeaderType, mq.HeaderSource} {
		require.Equal(t, first.Header.Get(key), replay.Header.Get(key), key)
	}
	require.Equal(t, r.ID+"-r1", replay.Header.Get(mq.HeaderMsgID))
	require.Equal(t, "1", replay.Header.Get(mq.HeaderReplay))
	m.awaitPending(t, r, `p.status='MISSING' AND p.checks>=3 AND p.replay_no=1 AND p.replay_sequence>p.stream_sequence
	AND p.replayed_at>p.published_at+INTERVAL '10 minutes' AND p.payload IS NOT NULL AND p.headers IS NOT NULL
	AND p.wire_digest=? AND p.record_bytes>0`, r.WireDigest)
}

func (m *archiveMatrix) finish(t *testing.T, r *archiveEvidence) {
	t.Helper()
	m.now.offset.Add(int64(75 * time.Second))
	m.awaitPending(t, r, `p.status='MATCH' AND p.checks>=4 AND p.replay_no=1 AND p.wire_digest=?
	AND p.checked_at>p.replayed_at AND p.payload IS NULL AND p.headers IS NULL AND p.record_bytes=0`, r.WireDigest)
	require.Equal(t, 1, signalCount(t, m.rules, m.tenant,
		`SELECT count(r.id) FROM rule_replay r JOIN mq_outbox a ON a.tenant_id=r.tenant_id AND a.id=r.audit_id
		WHERE r.tenant_id=? AND r.original_mid=? AND r.replay_no=1 AND r.policy_revision=1
		AND r.status='CONFIRMED' AND r.wire_digest=? AND a.subject=?`,
		r.ID, r.WireDigest, mq.AuditSubject("rule", "archive", "approved")))
	require.Zero(t, signalCount(t, m.rules, m.tenant, "SELECT count(id) FROM rule_archive_gap WHERE tenant_id=?"))
	c, err := m.bus.JetStream().Consumer(t.Context(), mq.StreamRuleExec, matrixArchiveWriter)
	require.NoError(t, err)
	require.EventuallyWithT(t, func(x *assert.CollectT) {
		info, err := c.Info(t.Context())
		require.NoError(x, err)
		require.Equal(x, uint64(1), info.AckFloor.Consumer)
		require.Equal(x, uint64(r.Sequence+1), info.AckFloor.Stream)
		require.Zero(x, info.NumAckPending)
	}, 10*time.Second, 100*time.Millisecond)
}
