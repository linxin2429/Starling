//go:build integration

package server

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

func (r *writerRig) activateWriter(t *testing.T) proof.Guard {
	t.Helper()
	ctx := t.Context()
	js := r.conn.JetStream()
	epoch := idgen.New()
	opts := mq.StreamOptions{Replicas: 1}
	require.NoError(t, mq.EnsureStreams(ctx, js, mq.ProcGuardStream(epoch, opts), mq.ProcPlanStream(epoch, 0, opts),
		mq.IngestReceiptsStream(opts), mq.RuleExecStream(opts)))
	r.prebuildWriter(t)
	pos := func(stream string) proof.Position {
		t.Helper()
		s, err := js.Stream(ctx, stream)
		require.NoError(t, err)
		return proof.Position{Name: stream, CreatedAt: s.CachedInfo().Created}
	}
	u := mq.UplinkStreamNames(1)[0]
	_, err := js.CreateConsumer(ctx, u, jetstream.ConsumerConfig{
		Durable: "processor-uplink", AckPolicy: jetstream.AckExplicitPolicy,
		FilterSubjects: []string{"iot.up.>"}, AckWait: 30 * time.Second, MaxDeliver: mq.ServerMaxDeliver, MaxAckPending: 1024,
	})
	require.NoError(t, err)
	_, err = js.CreateConsumer(ctx, mq.StreamScriptRetry, jetstream.ConsumerConfig{
		Durable:        "processor-script-p0",
		FilterSubjects: []string{mq.ScriptRetrySubject("p0", false), mq.ScriptRetrySubject("p0", true)},
		AckWait:        30 * time.Second, MaxDeliver: mq.ServerMaxDeliver, MaxAckPending: 4096, AckPolicy: jetstream.AckExplicitPolicy,
	})
	require.NoError(t, err)
	guard, err := proof.NewStore(r.conn).InitGuard(ctx, proof.Guard{Epoch: epoch.String(), BlockSize: 1})
	require.NoError(t, err)
	b := proof.Baseline{
		Epoch: guard.Epoch, BlockSize: 1, CapturedAt: time.Now().UTC(),
		Uplink: []proof.Position{pos(u)}, Events: []proof.Position{pos(mq.EventsStreamNames(1)[0])},
		Plans:       []proof.Position{pos(mq.PartitionStreamName(mq.StreamProcPlan, 0))},
		ScriptRetry: pos(mq.StreamScriptRetry), GuardStream: pos(mq.StreamProcGuard),
		Receipts: pos(mq.StreamIngestReceipts), Guards: []proof.Guard{guard},
	}
	b.GuardStream.LastSeq = guard.GuardSeq
	require.NoError(t, b.Validate())
	raw, err := json.Marshal(&b)
	require.NoError(t, err)
	cfg := &r.cfg.Writer.Ingest
	cfg.SourceEpoch, cfg.BlockSize, cfg.ScriptPools = b.Epoch, b.BlockSize, []string{"p0"}
	cfg.BaselinePath = filepath.Join(t.TempDir(), "baseline.json")
	require.NoError(t, os.WriteFile(cfg.BaselinePath, raw, 0o600))
	cfg.PlanMaintainerNATS = r.cfg.NATS
	cfg.PlanMaintainerNATS.User = "ingest-plan-maintainer"
	cfg.PlanMaintainerNATS.Password = rand.Text()
	r.cfg.Latest.ProofEpoch = idgen.NewString()
	r.cfg.DB.DSN = strings.Replace(r.cfg.DB.DSN, r.pg.Roles.App+"@", r.pg.Roles.Writer+"@", 1)
	return guard
}

func (r *writerRig) readyCut(t *testing.T, seq int64) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var ready bool
		err := r.pg.App.Conn(t.Context()).Raw(`SELECT EXISTS(SELECT 1 FROM ingest_checkpoint
 WHERE state='ready' AND uplink[1]>=? AND settled_at IS NOT NULL)`, seq).Scan(&ready).Error
		assert.NoError(c, err)
		assert.True(c, ready)
	}, 20*time.Second, 100*time.Millisecond)
}

func (r *writerRig) qualified(t *testing.T, at time.Time, value int64, eligible bool) mq.PubAck {
	t.Helper()
	ev := r.property(at, rpm(value))
	payload, ok := ev.Payload.(*eventv1.DeviceEvent)
	require.True(t, ok)
	p := payload.GetProperty()
	p.SourceEpoch, p.SourceSeq, p.SourcePartition = r.cfg.Writer.Ingest.SourceEpoch, 1, new(uint32)
	p.GetPoints()[0].RuleEligible = new(eligible)
	ev.Time = at
	ack := r.send(t, ev)
	r.acked(t, ack, service.WriterLatest, service.WriterTD)
	return ack
}

func (r *writerRig) archive(t *testing.T) {
	t.Helper()
	at := time.Now().UTC().Truncate(time.Millisecond)
	rule, mid := idgen.New(), idgen.NewV7At(at)
	record := &eventv1.RuleExecutionRecorded{
		TenantId: r.tenant.String(), RuleId: rule.String(), RecordId: mid.String(),
		RecordTime: timestamppb.New(at), ExecutionId: idgen.NewString(), BindingId: idgen.NewString(), VersionId: idgen.NewString(),
		Revision: 2, State: eventv1.RuleExecutionRecorded_STATE_SUCCEEDED, InputMid: idgen.NewString(),
		RootMid: idgen.NewString(), SourceKind: eventv1.RuleExecutionRecorded_SOURCE_KIND_MANUAL, Restricted: true,
		Duration: durationpb.New(13 * time.Millisecond), ActionCount: 3,
	}
	body, err := proto.Marshal(record)
	require.NoError(t, err)
	ev := mq.Event{
		Type: mq.CETypeRuleExecutionRecorded, Source: mq.SourceOf("rule"), Tenant: r.tenant, ID: mid,
		Time: at, Subject: mq.RuleExecSubject(r.tenant), Data: body,
	}
	r.acked(t, r.send(t, ev), service.WriterRuleExec)
	require.Empty(t, r.deadLetters(t))
	q := tdx.NewQuery(schema.OpsDatabase, schema.RuleExec).Select(tdx.Col("wire_digest")).
		Tenant(idgen.Compact(r.tenant)).Where("rule_id", tdx.OpEq, idgen.Compact(rule)).
		TimeRange(at, at.Add(time.Millisecond)).Limit(2)
	rows, _, err := tdx.QueryRows(t.Context(), r.admin, q, func(row *sql.Rows) (string, error) {
		var s string
		err := row.Scan(&s)
		return s, err
	})
	require.NoError(t, err)
	digest := sha256.Sum256(body)
	require.Equal(t, []string{hex.EncodeToString(digest[:])}, rows)
}

func TestWriterEvidence(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r := newWriterRig(t)
	g := r.activateWriter(t)
	unit := r.run(t, "writer-p3", conf.UnitWriter)
	r.ready(t)
	r.ensureModel(t, 1)
	r.readyCut(t, 0)
	js := r.conn.JetStream()
	_, err := js.Publish(ctx, mq.UplinkSubject(0), []byte{1})
	require.NoError(t, err)
	plans := proof.NewStore(r.conn)
	_, err = plans.Select(ctx, g, 1, "ingress", []byte{1})
	require.NoError(t, err)
	at := time.Now().UTC().Truncate(time.Millisecond)
	r.qualified(t, at, 17, true)
	r.qualified(t, at, 22, false)
	final := r.qualified(t, at, 53, true)
	require.Empty(t, r.deadLetters(t))
	key := schema.Key{TenantID: r.tenant, ProductID: r.product}
	require.Equal(t, 1, r.rows(t, "iot_d30", schema.ProductTable("iot_d30", key).Stable))
	require.Equal(t, 2, r.rows(t, "iot_d30", schema.MirrorTable("iot_d30", key).Stable))
	r.confirmScript(t, g, final)
	r.readyCut(t, 1)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		guard, err := plans.ReadGuard(ctx, g.Epoch, 0)
		assert.NoError(c, err)
		assert.EqualValues(c, 1, guard.RetiredThrough)
		n, err := plans.Count(ctx, guard, 1, 1)
		assert.NoError(c, err)
		assert.Zero(c, n)
	}, 8*time.Second, 100*time.Millisecond)
	r.archive(t)
	r.checkEventEvidence(t)
	unit.stop()
	r.checkLostIdentity(t)
}

// 无落表目标和模拟消息也须由订阅者实际处理。旧资格消息照常展示，但不能跨过其真实缺位。
func (r *writerRig) checkEventEvidence(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	at := time.Now().UTC().Truncate(time.Millisecond)
	raw := r.event(at)
	raw.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_RAW
	raw.Payload = &eventv1.DeviceEvent_Raw{Raw: &eventv1.RawMessage{Topic: "device/post", Payload: []byte{1}}}
	ev := r.deviceEvent(mq.EventTypeRaw, mq.CETypeRawReported, raw)
	ev.Time = at
	r.acked(t, r.send(t, ev), service.WriterTD)
	status := r.event(at)
	status.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS
	status.Payload = &eventv1.DeviceEvent_Connectivity{Connectivity: &eventv1.ConnectivityChange{
		State: eventv1.ConnectivityState_CONNECTIVITY_STATE_SLEEP, Epoch: 12, Reason: "sleep",
	}}
	ev = r.deviceEvent(mq.EventTypeStatus, mq.CETypeStatusChanged, status)
	ev.Time = at
	r.acked(t, r.send(t, ev), service.WriterTD)
	ev = r.property(at, rpm(55))
	ev.Time = at
	simulated, ok := ev.Payload.(*eventv1.DeviceEvent)
	require.True(t, ok)
	simulated.Simulated = true
	p := simulated.GetProperty()
	p.SourceEpoch, p.SourcePartition, p.SourceSeq = r.cfg.Writer.Ingest.SourceEpoch, new(uint32), 1
	p.GetPoints()[0].RuleEligible = new(false)
	last := r.send(t, ev)
	r.acked(t, last, service.WriterTD, service.WriterLatest)
	require.Empty(t, r.deadLetters(t))
	ev = r.property(at, rpm(91))
	ev.Time = at
	r.acked(t, r.send(t, ev), service.WriterTD, service.WriterLatest)
	r.qualified(t, at, 108, true)
	var seq int64
	require.NoError(t, r.pg.Writer.Conn(ctx).Raw(`SELECT contiguous_seq FROM ingest_progress
        WHERE stream='EVENTS_0'`).Scan(&seq).Error)
	require.EqualValues(t, last.Sequence, seq)
	require.NoError(t, r.pg.App.InTx(db.WithTenant(ctx, r.tenant.String()), func(ctx context.Context) error {
		var count int64
		const query = `SELECT count(id) FROM coverage_gap WHERE tenant_id=? AND state='open'
        AND cause='upgrade' AND sources=2 AND range_start=? AND range_end=?`
		if err := r.pg.App.Conn(ctx).Raw(query, r.tenant, at, at.Add(time.Millisecond)).Scan(&count).Error; err != nil {
			return err
		}
		require.EqualValues(t, 1, count)
		return nil
	}))
	require.Empty(t, r.deadLetters(t))
}

// 初次处理凭证已经确认脚本转存，不能越过尚待处理的转存凭证直接选定事件目标。
func (r *writerRig) confirmScript(t *testing.T, g proof.Guard, final mq.PubAck) {
	t.Helper()
	ctx := t.Context()
	cfg := proof.ReceiptConfig{Epoch: g.Epoch, Partitions: 1, ScriptPools: []string{"p0"}}
	retry, err := r.conn.JetStream().Publish(ctx, mq.ScriptRetrySubject("p0", false), []byte{1})
	require.NoError(t, err)
	require.EqualValues(t, 1, retry.Sequence)
	r.publishReceipt(t, cfg, &eventv1.IngestReceiptBatch{
		Mid: idgen.NewString(), SourceEpoch: g.Epoch,
		SourceKind: eventv1.IngestReceiptBatch_SOURCE_KIND_UPLINK,
		Source:     &eventv1.IngestReceiptBatch_SourcePartition{}, SourceSequences: []int64{1},
		MaxRetrySeq: 1, MaxEventSeq: []int64{0},
	})
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var state string
		err := r.pg.App.Conn(ctx).Raw(`SELECT state FROM ingest_checkpoint
 WHERE uplink[1]>=1 ORDER BY cut_at LIMIT 1`).Scan(&state).Error
		assert.NoError(c, err)
		assert.Equal(c, "retry", state)
	}, 15*time.Second, 100*time.Millisecond)
	guard, err := proof.NewStore(r.conn).ReadGuard(ctx, g.Epoch, 0)
	require.NoError(t, err)
	require.Zero(t, guard.RetiredThrough)
	r.publishReceipt(t, cfg, &eventv1.IngestReceiptBatch{
		Mid: idgen.NewString(), SourceEpoch: g.Epoch,
		SourceKind:      eventv1.IngestReceiptBatch_SOURCE_KIND_SCRIPT_RETRY,
		Source:          &eventv1.IngestReceiptBatch_ScriptPool{ScriptPool: "p0"},
		SourceSequences: []int64{1}, MaxEventSeq: []int64{int64(final.Sequence)},
	})
}

func (r *writerRig) publishReceipt(t *testing.T, cfg proof.ReceiptConfig, batch *eventv1.IngestReceiptBatch) {
	t.Helper()
	ctx := t.Context()
	msg, err := cfg.Build(ctx, mq.NewBuilder("processor", clock.Real(), nil), batch)
	require.NoError(t, err)
	ack, err := r.publish.PublishMsg(ctx, msg)
	require.NoError(t, err)
	r.acked(t, ack, service.WriterReceipt)
}

// 和 iotctl 一样在激活前预建计划内的四个写入 durable，writer 不得自动补建。
func (r *writerRig) prebuildWriter(t *testing.T) {
	t.Helper()
	js := r.conn.JetStream()
	for _, name := range []string{service.WriterTD, service.WriterReceipt, service.WriterLatest, service.WriterRuleExec} {
		s := consumerSpec(name, 1)
		if name == service.WriterTD {
			s.FilterSubjects = []string{mq.EventsFilter()}
		}
		_, err := js.CreateConsumer(t.Context(), s.Streams[0], jetstream.ConsumerConfig{
			Durable: name, FilterSubjects: s.FilterSubjects, AckWait: s.AckWait, MaxAckPending: s.MaxAckPending,
			MaxDeliver: mq.ServerMaxDeliver, AckPolicy: jetstream.AckExplicitPolicy,
		})
		require.NoError(t, err)
	}
}
