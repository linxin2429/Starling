//go:build integration

package server

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json/v2"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	dlqdata "github.com/linxin2429/Starling/services/data/internal/data/dlq"
	"github.com/linxin2429/Starling/services/data/internal/data/ingress"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/service"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

type recoveryRig struct {
	d    *testutil.DB
	j    *pg.Journal
	job  *pg.Recovery
	keys map[uuid.UUID]ed25519.PrivateKey
}

func recoveryInspector(t *testing.T, at time.Time) *ingress.Inspector {
	t.Helper()
	ctx := t.Context()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{mqtest.StartNATS(t)}
	cfg.Partitions = 1
	conn, err := mq.Connect(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	js := conn.JetStream()
	pos := func(cfg jetstream.StreamConfig) proof.Position {
		st, err := js.CreateStream(ctx, cfg)
		require.NoError(t, err)
		return proof.Position{Name: cfg.Name, CreatedAt: st.CachedInfo().Created}
	}
	opts := mq.StreamOptions{Replicas: 1}
	id := idgen.New()
	b := &proof.Baseline{
		Epoch: id.String(), CapturedAt: at.UTC().Truncate(time.Millisecond), BlockSize: 4096,
		Uplink:      []proof.Position{pos(mq.UplinkStream(0, opts))},
		Events:      []proof.Position{pos(mq.EventsStream(0, opts))},
		Plans:       []proof.Position{pos(mq.ProcPlanStream(id, 0, opts))},
		ScriptRetry: pos(mq.ScriptRetryStream(opts)), Receipts: pos(mq.IngestReceiptsStream(opts)),
		GuardStream: pos(mq.ProcGuardStream(id, opts)),
	}
	pos(mq.DLQStream(opts))
	g, err := proof.NewStore(conn).InitGuard(ctx, proof.Guard{Epoch: b.Epoch, BlockSize: b.BlockSize})
	require.NoError(t, err)
	b.Guards = []proof.Guard{g}
	b.GuardStream.LastSeq = g.GuardSeq
	sub := func(name, durable string, wait, maxDeliver, pending int, filters ...string) {
		_, err := js.CreateConsumer(ctx, name, jetstream.ConsumerConfig{
			Durable: durable, FilterSubjects: filters, AckWait: time.Duration(wait) * time.Second, MaxDeliver: maxDeliver,
			MaxAckPending: pending, AckPolicy: jetstream.AckExplicitPolicy,
		})
		require.NoError(t, err)
	}
	sub(b.Uplink[0].Name, "processor-uplink", 30, 8, 1024, "iot.up.>")
	sub(b.ScriptRetry.Name, "processor-script-fast", 30, 20, 4096,
		mq.ScriptRetrySubject("fast", false), mq.ScriptRetrySubject("fast", true))
	sub(b.Events[0].Name, "data-writer-tdengine", 60, 8, 6512, mq.EventsFilter())
	sub(b.Events[0].Name, "data-writer-latest", 30, 8, 2560, mq.EventTypeFilter(mq.EventTypeProp))
	sub(b.Receipts.Name, "data-ingest-receipt", 30, 8, 2048, mq.IngestReceiptFilter())
	return &ingress.Inspector{
		Conn: conn, Maintainer: conn, Clock: clock.Real(), Baseline: b, Pools: []string{"fast"}, Replicas: 1,
	}
}

func newRecoveryRig(t *testing.T, d *testutil.DB, i *ingress.Inspector) *recoveryRig {
	ctx := t.Context()
	clk := clock.Real()
	j := &pg.Journal{DB: d.Writer, Clock: clk, Owner: idgen.New(), Partitions: 1, Epoch: uuid.MustParse(i.Baseline.Epoch)}
	require.NoError(t, j.Activate(ctx, i.Baseline, i.Pools))
	hash, err := i.WriterIdentity(ctx)
	require.NoError(t, err)
	require.NoError(t, j.BindWriter(ctx, hash))
	w := outbox.NewWriter(outbox.WriterOptions{Service: "data", Clock: clk})
	a, err := audit.NewRecorder("data", w, audit.WithClock(clk))
	require.NoError(t, err)
	keys := map[uuid.UUID]ed25519.PrivateKey{}
	pub := map[uuid.UUID]ed25519.PublicKey{}
	for range 2 {
		p, k, err := ed25519.GenerateKey(nil)
		require.NoError(t, err)
		id := idgen.New()
		keys[id], pub[id] = k, p
	}
	job := &pg.Recovery{DB: d.Migrator, Clock: clk, Inspector: i, Keys: pub, Audit: a}
	return &recoveryRig{d: d, j: j, job: job, keys: keys}
}

func (r *recoveryRig) approve(t *testing.T, raw []byte) []byte {
	votes := make([]coverage.Approval, 0, len(r.keys))
	for id, k := range r.keys {
		votes = append(votes, coverage.Approval{Operator: id, Signature: ed25519.Sign(k, raw)})
	}
	out, err := json.Marshal(votes)
	require.NoError(t, err)
	return out
}

func (r *recoveryRig) round(t *testing.T) {
	t.Helper()
	_, err := r.j.Round(t.Context(), r.job.Inspector)
	require.NoError(t, err)
	require.NoError(t, r.j.Release(t.Context()))
}

// 消费 E1 后只有原始死信，E2 由生产重放适配器发布，E2 的原始字节必须保持不变。
func (r *recoveryRig) replayEvent(t *testing.T) *coverage.ReplayWitness {
	t.Helper()
	ctx := t.Context()
	cfg := conf.DefaultConfig()
	cfg.NATS.Partitions = 1
	src := dlqRig{w: &wiring{cfg: &cfg}}
	letter := src.propertyLetter(t, r.j.Epoch, r.j.Clock.Now().UTC().Truncate(time.Millisecond), 1)
	conn := r.job.Inspector.Conn
	js := conn.JetStream()
	input, err := js.Publish(ctx, mq.UplinkSimSubject(0), []byte("isolated sample"))
	require.NoError(t, err)
	sub, err := js.Consumer(ctx, input.Stream, "processor-uplink")
	require.NoError(t, err)
	delivered, err := sub.Next(jetstream.FetchMaxWait(2 * time.Second))
	require.NoError(t, err)
	var body eventv1.DeviceEvent
	require.NoError(t, proto.Unmarshal(letter.Data, &body))
	body.GetProperty().SourceSeq = coverage.Sequence(input.Sequence)
	letter.Data, err = proto.Marshal(&body)
	require.NoError(t, err)
	stream := letter.Header.Get(mq.HeaderDLQStream)
	letter.Subject = mq.DLQSubject("data", "data-writer-tdengine")
	letter.MsgID = "dlq-" + stream + "-1-data-writer-tdengine"
	letter.Header.Set(mq.HeaderDLQConsumer, "data-writer-tdengine")
	ev := letter
	ev.Subject, ev.MsgID, ev.Header = letter.Header.Get(mq.HeaderDLQSubject), "", nil
	pub := mq.NewPublisher(conn, mq.PublisherOptions{Service: "data"})
	ack, err := pub.Publish(ctx, ev)
	require.NoError(t, err)
	require.EqualValues(t, 1, ack.Sequence)
	_, _, err = r.j.Confirm(ctx, []coverage.Completion{{
		Stream: input.Stream, Sequences: []int64{coverage.Sequence(input.Sequence)},
		MaxEventSeq: []int64{coverage.Sequence(ack.Sequence)},
	}})
	require.NoError(t, err)
	require.NoError(t, delivered.DoubleAck(ctx))
	r.deliver(t, stream, 1, ev.Data)
	e := pg.Evidence{DB: r.d.App, Clock: r.j.Clock}
	require.NoError(t, e.RecordGap(ctx, coverage.Incident{
		TenantID: ev.Tenant, Sources: coverage.RawGap | coverage.MirrorGap, Cause: "missing",
		IncidentID: coverage.IncidentKey(r.j.Epoch, stream, 1), Start: ev.Time, End: ev.Time.Add(time.Millisecond),
		Stream: stream, Sequence: 1,
	}))
	ack, err = pub.Publish(ctx, letter)
	require.NoError(t, err)
	v, err := protovalidate.New()
	require.NoError(t, err)
	decoder := service.Decoder{Partitions: 1, Validator: v}
	source := dlqdata.NewStream(conn, pub, dlqdata.ReplayOptions{
		Activation: e.Activation, Partitions: 1, Fence: dlqdata.ReplayGuard{Evidence: e, Conn: conn},
		ValidateDevice: decoder.ValidateDLQEvent,
	})
	m, err := source.Get(ctx, ack.Sequence)
	require.NoError(t, err)
	require.True(t, m.Replayable)
	dup, err := source.Publish(ctx, m, 1)
	require.NoError(t, err)
	require.False(t, dup)
	r.deliver(t, stream, 2, ev.Data)
	wire := sha256.Sum256(ev.Data)
	return &coverage.ReplayWitness{
		TenantID: ev.Tenant, Original: 1, Target: 2, Epoch: r.j.Epoch, Stream: stream, MID: ev.ID, WireDigest: wire[:],
	}
}

func (r *recoveryRig) deliver(t *testing.T, stream string, seq int, body []byte) {
	for _, durable := range []string{"data-writer-tdengine", "data-writer-latest"} {
		sub, err := r.job.Inspector.Conn.JetStream().Consumer(t.Context(), stream, durable)
		require.NoError(t, err)
		m, err := sub.Next(jetstream.FetchMaxWait(2 * time.Second))
		require.NoError(t, err)
		md, err := m.Metadata()
		require.NoError(t, err)
		require.EqualValues(t, seq, md.Sequence.Stream)
		require.Equal(t, body, m.Data())
		require.NoError(t, m.DoubleAck(t.Context()))
	}
}

func TestIngestRecovery(t *testing.T) {
	ctx := t.Context()
	cluster, err := pkgtest.StartDurablePostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cluster.Terminate()) })
	for _, tc := range []struct {
		name string
		run  func(*recoveryRig, *testing.T)
	}{
		{"repair", (*recoveryRig).testRepair},
		{"isolation", (*recoveryRig).testIsolation},
		{"upstream", (*recoveryRig).testUpstream},
		{"archiveRetry", (*recoveryRig).archiveRetry},
		{"epoch", (*recoveryRig).testEpoch},
		{"command", (*recoveryRig).command},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := testutil.NewDB(t, cluster, clock.Real())
			i := recoveryInspector(t, clock.Real().Now().Add(-time.Hour))
			tc.run(newRecoveryRig(t, d, i), t)
		})
	}
	for _, tc := range []struct {
		name    string
		missing bool
	}{{"mirrorRetry", false}, {"missingEligibility", true}} {
		t.Run(tc.name, func(t *testing.T) {
			d := testutil.NewDB(t, cluster, clock.Real())
			i := recoveryInspector(t, clock.Real().Now().Add(-31*24*time.Hour))
			newRecoveryRig(t, d, i).mirrorGap(t, tc.missing)
		})
	}
}

func (r *recoveryRig) testRepair(t *testing.T) {
	ctx := t.Context()
	w := r.replayEvent(t)
	r.round(t)
	_, err := r.job.Inspect(ctx, coverage.Repair, r.j.Epoch, w)
	require.Error(t, err, "只有 PubAck、无写入链证明")
	_, changed, err := r.j.Confirm(ctx, []coverage.Completion{{Stream: w.Stream, Sequences: []int64{w.Target}}})
	require.NoError(t, err)
	require.True(t, changed)
	other := *w
	other.TenantID = idgen.New()
	_, err = r.job.Inspect(ctx, coverage.Repair, r.j.Epoch, &other)
	require.Error(t, err, "跨租户不能取证")
	manifest, err := r.job.Inspect(ctx, coverage.Repair, r.j.Epoch, w)
	require.NoError(t, err)
	var req coverage.RecoveryRequest
	require.NoError(t, json.Unmarshal(manifest, &req))
	require.Equal(t, w.MID, req.Witness.MID)
	require.Equal(t, w.WireDigest, req.Witness.WireDigest)
	approval := r.approve(t, manifest)
	require.Error(t, r.job.Apply(ctx, manifest, []byte("[]")))
	r.round(t)
	require.ErrorIs(t, r.job.Apply(ctx, manifest, approval), coverage.ErrIdentity, "取证后进度变化必须重新双签")
	manifest, err = r.job.Inspect(ctx, coverage.Repair, r.j.Epoch, w)
	require.NoError(t, err)
	approval = r.approve(t, manifest)
	r.rejectChangedWitness(t, manifest)
	missingAudit := *r.job
	missingAudit.Audit = nil
	require.ErrorIs(t, missingAudit.Apply(ctx, manifest, approval), coverage.ErrEvidence, "审计失败不能补位")
	var n int
	q := "SELECT contiguous_seq FROM ingest_progress WHERE source_epoch=? AND stream=?"
	require.NoError(t, r.d.Migrator.Conn(ctx).Raw(q, w.Epoch, w.Stream).Scan(&n).Error)
	require.Zero(t, n)
	require.NoError(t, r.job.Apply(ctx, manifest, approval))
	require.NoError(t, r.job.Apply(ctx, manifest, approval))
	require.NoError(t, r.d.Migrator.Conn(ctx).Raw(q, w.Epoch, w.Stream).Scan(&n).Error)
	require.Equal(t, 2, n)
	err = r.d.Migrator.InTx(db.WithTenant(ctx, w.TenantID.String()), func(ctx context.Context) error {
		var cause string
		q := "SELECT cause FROM coverage_gap WHERE tenant_id=? AND state='open'"
		require.NoError(t, r.d.Migrator.Conn(ctx).Raw(q, w.TenantID).Scan(&cause).Error)
		require.Equal(t, "write", cause)
		return nil
	})
	require.NoError(t, err)
	r.round(t)
	_, err = r.job.Inspect(ctx, coverage.Repair, r.j.Epoch, w)
	require.Error(t, err)
}

func (r *recoveryRig) seedOld(t *testing.T, tenant uuid.UUID) {
	ctx := t.Context()
	const add = `INSERT INTO tenant_storage(id,storage_tier,periods,aggregate_version)
 VALUES (?,'d30','[{"tier":"d30"}]',1)`
	require.NoError(t, r.d.Migrator.Conn(ctx).Exec(add, tenant).Error)
	e := pg.Evidence{DB: r.d.App, Clock: r.j.Clock}
	start := r.job.Inspector.Baseline.CapturedAt.Add(time.Minute)
	require.NoError(t, e.RecordGap(ctx, coverage.Incident{
		TenantID: tenant, Sources: coverage.StatusGap, Cause: "missing",
		IncidentID: idgen.New(), Start: start, End: start.Add(time.Millisecond), Stream: "EVENTS_0", Sequence: 1,
	}))
	err := r.d.Migrator.InTx(db.WithTenant(ctx, tenant.String()), func(ctx context.Context) error {
		tx := r.d.Migrator.Conn(ctx)
		const prefix = `INSERT INTO status_prefix(id,tenant_id,device_id,product_id,source_epoch,source)
 VALUES (?,?,?,?,?,'pending')`
		require.NoError(t, tx.Exec(prefix, idgen.New(), tenant, idgen.New(), idgen.New(), r.j.Epoch).Error)
		const cp = `INSERT INTO data_prefix_checkpoint(id,tenant_id,source_epoch,cut_at,batch_id,next_fold_at)
 VALUES (?,?,?,?,?,?)`
		return tx.Exec(cp, idgen.New(), tenant, r.j.Epoch, start, idgen.New(), start).Error
	})
	require.NoError(t, err)
}

func (r *recoveryRig) testEpoch(t *testing.T) {
	ctx := t.Context()
	old := r.job.Inspector
	w := r.replayEvent(t)
	tenant := w.TenantID
	_, changed, err := r.j.Confirm(ctx, []coverage.Completion{{Stream: w.Stream, Sequences: []int64{w.Target}}})
	require.NoError(t, err)
	require.True(t, changed)
	r.seedOld(t, tenant)
	r.round(t)
	// 没有切换 WAL 的当前主库即使有双签也不得自行批准 timeline。
	raw, err := r.job.Inspect(ctx, coverage.Timeline, r.j.Epoch, nil)
	require.NoError(t, err)
	require.ErrorIs(t, r.job.Apply(ctx, raw, r.approve(t, raw)), coverage.ErrIdentity)
	require.NoError(t, r.j.Block(ctx, true))
	_, err = r.job.Inspect(ctx, coverage.Timeline, r.j.Epoch, nil)
	require.Error(t, err)
	r.job.Clock = clock.NewFake(r.j.Clock.Now().Add(-10 * time.Minute))
	raw, err = r.job.Inspect(ctx, coverage.Seal, r.j.Epoch, nil)
	require.NoError(t, err)
	approval := r.approve(t, raw)
	require.NoError(t, r.job.Apply(ctx, raw, approval))
	require.NoError(t, r.job.Apply(ctx, raw, approval))
	require.Error(t, r.j.Activate(ctx, old.Baseline, old.Pools))
	_, err = r.job.Inspect(ctx, coverage.Seal, r.j.Epoch, nil)
	require.ErrorIs(t, err, coverage.ErrEvidence)
	r.job.Clock = clock.Real()
	_, err = r.job.Inspect(ctx, coverage.Activate, r.j.Epoch, nil)
	require.Error(t, err)
	next := recoveryInspector(t, r.job.Clock.Now())
	r.job.Inspector = next
	raw, err = r.job.Inspect(ctx, coverage.Activate, r.j.Epoch, nil)
	require.NoError(t, err)
	approval = r.approve(t, raw)
	r.interruptActivation(t, raw, approval)
	require.NoError(t, r.job.Apply(ctx, raw, approval))
	require.NoError(t, r.job.Apply(ctx, raw, approval))
	r.assertEpoch(t, tenant)
}

func (r *recoveryRig) assertEpoch(t *testing.T, tenant uuid.UUID) {
	ctx := t.Context()
	b := r.job.Inspector.Baseline
	err := r.d.Migrator.InTx(db.WithTenant(ctx, tenant.String()), func(ctx context.Context) error {
		tx := r.d.Migrator.Conn(ctx)
		count := func(n int, q string, args ...any) {
			t.Helper()
			var got int
			require.NoError(t, tx.Raw(q, args...).Scan(&got).Error)
			require.Equal(t, n, got)
		}
		count(2, "SELECT count(*) FROM data_retired_prefix WHERE tenant_id=? AND source_epoch=?", tenant, r.j.Epoch)
		count(0, "SELECT count(*) FROM status_prefix WHERE tenant_id=?", tenant)
		count(0, "SELECT count(*) FROM data_prefix_checkpoint WHERE tenant_id=?", tenant)
		count(2, `SELECT count(*) FROM coverage_gap WHERE tenant_id=? AND state='lost' AND status_loss_revision>0
 AND watermarks->>'epoch'=?`, tenant, r.j.Epoch.String())
		count(3, `SELECT count(*) FROM data_coverage WHERE tenant_id=? AND source_epoch=? AND loss_through=?
 AND complete_from>=loss_through AND revision>1`, tenant, b.Epoch, b.CapturedAt)
		count(3, `SELECT count(*) FROM ingest_progress WHERE source_epoch=? AND frozen_reason IS NOT NULL`, r.j.Epoch)
		count(1, `SELECT count(*) FROM ingest_bitmap b JOIN ingest_progress p ON p.id=b.progress_id
 WHERE p.source_epoch=? AND p.stream='EVENTS_0' AND p.contiguous_seq=0
 AND get_bit(b.bits,0)=0 AND get_bit(b.bits,1)=1`, r.j.Epoch)
		count(1, "SELECT count(*) FROM ingest_checkpoint WHERE source_epoch=? AND state='gap'", r.j.Epoch)
		count(1, `SELECT count(*) FROM ingest_health WHERE source_epoch=? AND blocked AND checked_at IS NULL`, b.Epoch)
		count(1, `SELECT count(*) FROM ingest_retired_epoch WHERE source_epoch=? AND next_epoch=?
 AND activated_at IS NOT NULL AND jsonb_array_length(health)=1
 AND NOT jsonb_exists(health->0,'recovery_tenant')`, r.j.Epoch, b.Epoch)
		count(1, `SELECT count(*) FROM ingest_recovery_audit WHERE action='activate' AND operator_one<>operator_two
 AND finished_at IS NOT NULL`)
		return nil
	})
	require.NoError(t, err)
	r.j.Epoch = uuid.MustParse(b.Epoch)
	require.NoError(t, r.j.Activate(ctx, b, r.job.Inspector.Pools))
	r.round(t)
}
