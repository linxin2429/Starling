//go:build integration

package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

// heldPublication 在已决定的快照和 PubAck 之间建立屏障。两名持有者独立确认同一条持久快照。
type heldPublication struct {
	revision    uint64
	fire        chan *biz.Timer
	release     chan struct{}
	releaseOnce sync.Once
	cancel      context.CancelFunc
	done        chan struct{}
}

func (p *heldPublication) Revision() uint64           { return p.revision }
func (*heldPublication) Verify(context.Context) error { return nil }
func (*heldPublication) Run(ctx context.Context, _ int, _ biz.Lease) biz.ShardStats {
	<-ctx.Done()
	return biz.ShardStats{}
}

func (p *heldPublication) Publish(ctx context.Context, timers []*biz.Timer) []biz.FireResult {
	select {
	case p.fire <- timers[0]:
	case <-ctx.Done():
		return []biz.FireResult{{Err: ctx.Err()}}
	}
	select {
	case <-p.release:
		return []biz.FireResult{{Duplicate: p.revision == 2}}
	case <-ctx.Done():
		return []biz.FireResult{{Err: ctx.Err()}}
	}
}

func (p *heldPublication) waitEvent(t *testing.T) *biz.Timer {
	t.Helper()
	select {
	case event := <-p.fire:
		return event
	case <-time.After(10 * time.Second):
		t.Fatal("未收到待发快照")
		return nil
	}
}

func (p *heldPublication) stop() {
	p.cancel()
	p.releaseOnce.Do(func() { close(p.release) })
	<-p.done
}

// 跨月用例推进历史月份的假时钟，保留真实 PG 锁和事务，仅将 SQL 时钟样本同步到虚拟时间线。
type historicalStore struct {
	*Store
	reference clock.Clock
}

func (s historicalStore) LockCandidates(ctx context.Context, tenant uuid.UUID, ids []uuid.UUID) (
	[]*biz.CronSchedule, time.Time, error,
) {
	plans, _, err := s.Store.LockCandidates(ctx, tenant, ids)
	return plans, s.reference.Now(), err
}

func (d *cronFixture) startPublisher(t *testing.T, shard int, revision uint64) *heldPublication {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	p := &heldPublication{
		revision: revision, fire: make(chan *biz.Timer, 1),
		release: make(chan struct{}), done: make(chan struct{}), cancel: cancel,
	}
	metrics, err := NewMetrics(nil, d.clk)
	require.NoError(t, err)
	options := d.cronOptions(t, true, 1000)
	options.Repo = historicalStore{Store: d.store, reference: d.clk}
	worker := biz.NewCronWorker(biz.NewCalendar(d.registrar(1000000), options), biz.CronWorkerOptions{
		Once: p, Scan: d.due, Maintenance: d.store, Publisher: p, Metrics: metrics,
		Tracer: noop.NewTracerProvider().Tracer("scheduler"), PublishTimeout: 30 * time.Second,
		BatchSize: 32, Batches: 2, PlatformTenant: uuid.MustParse(audit.PlatformTenantID), SystemRevision: 1,
	})
	go func() {
		defer close(p.done)
		worker.Run(ctx, shard, p)
	}()
	t.Cleanup(p.stop)
	return p
}

func TestLateAckAcrossMonth(t *testing.T) {
	ctx := t.Context()
	d := newCronFixture(t)
	d.clk.Set(time.Date(2024, 4, 30, 23, 59, 30, 0, time.UTC))
	req := d.change()
	d.apply(t, req, biz.Created)
	before := d.startPublisher(t, req.Shard(), 1)
	first := before.waitEvent(t)
	after := d.startPublisher(t, req.Shard(), 2)
	second := after.waitEvent(t)
	require.Equal(t, first, second)
	d.clk.Advance(40 * time.Second)
	disable := biz.CronChange{
		CronKey: req.CronKey, Disable: true, RequestID: uuid.New(), Definition: biz.Definition{Revision: 2},
	}
	d.apply(t, disable, biz.DisableSucceeded)
	current, err := d.calendar.GetCron(ctx, req.CronKey)
	require.NoError(t, err)
	require.NotNil(t, current.Pending)
	require.Equal(t, current.Pending.ID, first.FireID)
	require.EqualValues(t, 2, current.LastSeq)
	require.Zero(t, current.SettledSeq)
	var held int64
	require.NoError(t, d.admin.QueryRow(ctx, "SELECT held FROM cron_capacity WHERE tenant_id=$1", req.TenantID).Scan(&held))
	require.EqualValues(t, 1, held)
	after.stop()
	page, err := d.calendar.History(ctx, biz.CronQuery{CronKey: req.CronKey})
	require.NoError(t, err)
	require.Len(t, page.Rows, 2)
	require.Equal(t, first.FireID, page.Rows[0].ID)
	require.Equal(t, biz.GapDisabled, page.Rows[1].Reason)
	d.clk.Advance(31 * 24 * time.Hour)
	before.stop()
	var count int64
	require.NoError(t, d.admin.QueryRow(ctx, `SELECT count(id) FROM cron_occurrence
		WHERE id=$1 AND tenant_id=$2`, first.FireID, req.TenantID).Scan(&count))
	require.EqualValues(t, 1, count)
	require.NoError(t, d.admin.QueryRow(ctx, "SELECT held FROM cron_capacity WHERE tenant_id=$1", req.TenantID).Scan(&held))
	require.Zero(t, held)
}

func TestThousandthCronSlot(t *testing.T) {
	ctx := t.Context()
	d := newCronFixture(t)
	req := d.change()
	d.apply(t, req, biz.Created)
	// 预置前 999 份占用，只让两个请求争抢最后一个名额，不测吞吐或延迟。
	for _, stmt := range []string{
		`INSERT INTO cron_schedule
		(id,tenant_id,origin,owner,timer_key,shard,revision,state,start_at,scheduled_at,expression,time_zone,
		 tzdb_version,misfire_policy,payload,created_by,updated_by)
		SELECT gen_random_uuid(),$1,'business','rule','00000000-0000-7000-8000-'||lpad(n::text,12,'0'),
		 n%16,1,'active',now(),now(),'* * * * *','UTC','UTC','latest','','system:rule','system:rule'
		FROM generate_series(1,998) n`,
		`INSERT INTO cron_cursor
		(id,tenant_id,schedule_id,shard,last_seq,settled_seq,next_at,wake_at,attempts,created_by,updated_by)
		SELECT gen_random_uuid(),tenant_id,id,shard,0,0,start_at,start_at,0,'system:rule','system:rule'
		FROM cron_schedule WHERE tenant_id=$1 AND timer_key LIKE '00000000-%'`,
		"UPDATE cron_capacity SET held=999 WHERE tenant_id=$1",
	} {
		_, err := d.admin.Exec(ctx, stmt, req.TenantID)
		require.NoError(t, err)
	}
	candidates := []biz.CronChange{d.change(), d.change()}
	for i := range candidates {
		candidates[i].TenantID = req.TenantID
	}
	results := d.parallel(t, candidates)
	granted, rejected := 0, 0
	for _, res := range results {
		if res.err == nil {
			require.Equal(t, biz.Created, res.reply.Outcome)
			granted++
		} else {
			require.True(t, errorx.IsReason(res.err, errorx.ReasonQuotaExceeded), "%v", res.err)
			require.Equal(t, "cron_per_tenant", errorx.From(res.err).Metadata()["quota"])
			rejected++
		}
	}
	require.Equal(t, 1, granted)
	require.Equal(t, 1, rejected)
	for _, query := range []string{
		"SELECT count(id) FROM cron_schedule WHERE tenant_id=$1",
		"SELECT count(id) FROM cron_cursor WHERE tenant_id=$1",
		"SELECT held FROM cron_capacity WHERE tenant_id=$1",
	} {
		var n int
		require.NoError(t, d.admin.QueryRow(ctx, query, req.TenantID).Scan(&n))
		require.Equal(t, 1000, n)
	}
}

type changeResult struct {
	reply biz.CronResult
	err   error
}

func (d *cronFixture) parallel(t *testing.T, changes []biz.CronChange) []changeResult {
	t.Helper()
	start := make(chan struct{})
	var group sync.WaitGroup
	res := make([]changeResult, len(changes))
	for i := range changes {
		c := d.control(t, true, 1000, 1000000)
		group.Go(func() {
			<-start
			res[i].reply, res[i].err = c.Change(t.Context(), changes[i])
		})
	}
	close(start)
	group.Wait()
	return res
}

func TestConcurrentCreateAndRetry(t *testing.T) {
	d := newCronFixture(t)
	a := d.change()
	b := a
	b.RequestID = uuid.New()
	res := d.parallel(t, []biz.CronChange{a, b})
	outcomes := make([]biz.Outcome, 0, len(res))
	for _, r := range res {
		require.NoError(t, r.err)
		outcomes = append(outcomes, r.reply.Outcome)
	}
	require.ElementsMatch(t, []biz.Outcome{biz.Created, biz.Unchanged}, outcomes)
	first := d.change()
	for _, r := range d.parallel(t, []biz.CronChange{first, first}) {
		if r.err != nil {
			require.True(t, errorx.IsReason(r.err, errorx.ReasonConflict))
			continue
		}
		require.Equal(t, biz.Created, r.reply.Outcome)
	}
	d.apply(t, first, biz.Created)
	var count int
	require.NoError(t, d.admin.QueryRow(t.Context(), "SELECT count(id) FROM mq_outbox WHERE tenant_id=$1", first.TenantID).Scan(&count))
	require.Equal(t, 1, count)
}

func TestTimerEvidenceBytes(t *testing.T) {
	d := newCronFixture(t)
	ctx := t.Context()
	for _, owner := range []string{"rule", "alarm"} {
		k := biz.Key{Name: idgen.NewString(), Kind: "delay"}
		if owner == "alarm" {
			k.Kind = "escalation"
		}
		tenant := idgen.New()
		spec := biz.Spec{TenantID: tenant, Key: k, Version: 4, FireAt: d.clk.Now()}
		key := biz.TimerKey{TenantID: tenant, Owner: owner, Key: k}
		var previous uuid.UUID
		for _, payload := range [][]byte{nil, bytes.Repeat([]byte{0, 0xff}, 2048), nil} {
			spec.Payload = payload
			spec.Version++ // 改内容必须升版。末轮为第 7 版。
			_, err := d.calendar.Schedule(ctx, owner, []biz.Spec{spec})
			require.NoError(t, err)
			p, err := d.calendar.GetTimer(ctx, key)
			require.NoError(t, err)
			require.NotEqual(t, previous, p.FireID)
			previous = p.FireID
			digest := sha256.Sum256(payload)
			require.Equal(t, digest[:], p.PayloadDigest)
		}
		page, err := d.due.ListDue(ctx, k.Shard(owner, tenant), time.Time{}, biz.Cursor{}, 20)
		require.NoError(t, err)
		rows := page.Rows
		require.Len(t, rows, 1)
		_, err = d.due.MarkFired(ctx, []biz.FiredRef{{ID: rows[0].ID, FireID: previous}}, d.clk.Now())
		require.NoError(t, err)
		for _, version := range []int64{7, 8} {
			_, err = d.calendar.Cancel(ctx, owner, []biz.Ref{{TenantID: tenant, Key: k, MaxVersion: &version}})
			require.NoError(t, err)
			p, err := d.calendar.GetTimer(ctx, key)
			require.NoError(t, err)
			if version == 7 {
				require.Equal(t, biz.Fired, p.State)
				require.Equal(t, previous, p.FireID)
				require.Len(t, p.PayloadDigest, 32)
			} else {
				require.Equal(t, biz.Canceled, p.State)
				require.Nil(t, p.PayloadDigest)
				require.Equal(t, uuid.Nil, p.FireID)
			}
		}
	}
}
