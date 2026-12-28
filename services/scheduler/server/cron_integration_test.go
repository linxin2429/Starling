//go:build integration

package server

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/scheduler/conf"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

func TestCronSkipLockedTenantHead(t *testing.T) {
	f := environment(t)
	ctx := t.Context()
	const shard = 7
	tenant := idgen.New()
	// 游标 ID 与计划 ID 相同，所有键到期时间一致。构造按索引顺序排列的同租户同分片候选。
	var ids []uuid.UUID
	for n := 0; len(ids) < 21; n++ {
		key := biz.CronKey{Owner: "rule", TenantID: tenant, Name: fmt.Sprintf("00000000-0000-7000-8000-%012x", n)}
		if key.Shard() == shard {
			ids = append(ids, uuid.MustParse(key.Name))
		}
	}
	fire := time.Now().UTC().Truncate(time.Minute).Add(-time.Hour)
	_, err := f.admin.Exec(ctx, `INSERT INTO cron_schedule
		(id,tenant_id,owner,origin,timer_key,shard,revision,state,start_at,scheduled_at,expression,
		 time_zone,tzdb_version,misfire_policy,payload,created_by,updated_by)
		SELECT id,$1,'rule','business',id::text,$3,1,'active',$4,now(),$5,'UTC','UTC','latest','','system:rule','system:rule'
		FROM unnest($2::uuid[]) AS k(id)`, tenant, ids, shard, fire, fmt.Sprintf("%d %d * * *", fire.Minute(), fire.Hour()))
	require.NoError(t, err)
	_, err = f.admin.Exec(ctx, `INSERT INTO cron_cursor
		(id,tenant_id,schedule_id,shard,last_seq,settled_seq,next_at,wake_at,attempts,created_by,updated_by)
		SELECT id,tenant_id,id,shard,0,0,start_at,start_at,0,'system:rule','system:rule' FROM cron_schedule`)
	require.NoError(t, err)
	_, err = f.admin.Exec(ctx, `INSERT INTO cron_capacity (id,tenant_id,owner,held,created_by,updated_by)
		VALUES ($1,$2,'rule',21,'system:rule','system:rule')`, idgen.New(), tenant)
	require.NoError(t, err)
	tx, err := f.admin.Begin(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback(ctx)) }()
	locked, err := tx.Exec(ctx, "SELECT id FROM cron_schedule ORDER BY id LIMIT 20 FOR UPDATE")
	require.NoError(t, err)
	require.EqualValues(t, 20, locked.RowsAffected())
	f.cfg.Internal.Callers["rule"] = []string{conf.PermReadCron}
	f.cfg.Pagination.Key = strings.Repeat("p", 32)
	r := f.start(t, "skip-locked")
	call := f.signed(t, "rule", principal.TypeService)
	req := &schedulerv1.GetCronRequest{TenantId: tenant.String(), Key: ids[20].String()}
	require.Eventually(t, func() bool {
		p, err := r.client.GetCron(call, req)
		return err == nil && p.GetSettledSeq() == 1
	}, 8*time.Second, 40*time.Millisecond)
	r.stop(t)
	var writes int64
	require.NoError(t, tx.QueryRow(ctx, "SELECT sum(last_seq) FROM cron_cursor").Scan(&writes))
	require.EqualValues(t, 1, writes)
}

func TestCronRecovery(t *testing.T) {
	f := environment(t)
	f.cfg.Pagination.Key = strings.Repeat("a", 32)
	f.cfg.Pagination.PreviousKey = strings.Repeat("b", 32)
	f.cfg.Cron.Enabled = true
	f.cfg.Internal.Callers["rule"] = []string{
		conf.PermSchedule, conf.PermCancel, conf.PermReadTimer, conf.PermReadCron, conf.PermUpsertCron, conf.PermDisableCron,
	}
	f.cfg.Internal.Callers["data"] = []string{conf.PermReadCron, conf.PermDisableCron, conf.PermUpsertCron}
	f.cfg.Internal.Callers["alarm"] = []string{conf.PermSchedule, conf.PermCancel, conf.PermReadTimer}
	r := f.start(t, "before")
	require.Eventually(t, func() bool { return f.owners(t)["before"] == 16 }, 15*time.Second, 50*time.Millisecond)
	f.checkReadTimer(t, r)
	stream, err := f.js.Stream(t.Context(), mq.StreamTimers)
	require.NoError(t, err)
	info, err := stream.Info(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 1, info.State.Msgs)
	if info.State.Bytes == 0 || info.State.Bytes > math.MaxInt64 {
		t.Fatal("无法按 TIMERS 已用容量模拟流满")
	}
	limited := info.Config
	// 保持单条大小和总条数契约，让新持有者也能在真实的容量耗尽状态完成启动检查。
	limited.MaxBytes = int64(info.State.Bytes)
	_, err = f.js.UpdateStream(t.Context(), limited)
	require.NoError(t, err)
	fire := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Minute)
	req := &schedulerv1.UpsertCronRequest{
		TenantId: idgen.NewString(), Key: idgen.NewString(), Revision: 1, RequestId: uuid.NewString(), TimeZone: "UTC",
		Expression: fmt.Sprintf("%d %d * * *", fire.Minute(), fire.Hour()), StartTime: timestamppb.New(fire.Add(-48 * time.Hour)),
		MisfirePolicy: schedulerv1.MisfirePolicy_MISFIRE_POLICY_LATEST, Payload: []byte{0, 1, 2, 0xff},
	}
	f.checkCronPermissions(t, r, req)
	id := f.checkPendingCron(t, r, req, fire)
	r.stop(t)
	// 新持有者使用持久待发。注入 PubAck 后记账失败，先读到总线事件的消费者仍看不到未决前缀。
	f.cfg.Cron.Enabled = false
	second := f.start(t, "after")
	f.checkAckRecovery(t, second, stream, info.Config, req, id)
	f.checkCronLedger(t, second, req, id)
	second.stop(t)
	f.checkSystemChecks(t)
}

func (f *fixture) checkReadTimer(t *testing.T, r *replica) {
	t.Helper()
	ctx := f.signed(t, "alarm", principal.TypeService)
	item := &schedulerv1.TimerSpec{
		TenantId: idgen.NewString(), Kind: "storm", Key: idgen.NewString(), Version: 7, FireTime: timestamppb.Now(),
		Payload: []byte{0, 0xff, 12},
	}
	req := &schedulerv1.ScheduleTimersRequest{Timers: []*schedulerv1.TimerSpec{item}}
	res, err := r.client.ScheduleTimers(ctx, req)
	require.NoError(t, err)
	lookup := &schedulerv1.GetTimerRequest{TenantId: item.GetTenantId(), Key: item.GetKey(), Kind: item.GetKind()}
	digest := sha256.Sum256(item.GetPayload())
	require.Eventually(t, func() bool {
		got, err := r.client.GetTimer(ctx, lookup)
		return err == nil && got.GetState() == schedulerv1.TimerState_TIMER_STATE_FIRED &&
			got.GetFireId() == res.GetResults()[0].GetFireId() && bytes.Equal(got.GetPayloadDigest(), digest[:])
	}, 8*time.Second, 40*time.Millisecond)
	_, err = r.client.GetTimer(f.signed(t, "rule", principal.TypeService), lookup)
	require.True(t, errorx.IsReason(err, errorx.ReasonPermissionDenied))
	_, err = r.client.CancelTimers(ctx, &schedulerv1.CancelTimersRequest{Timers: []*schedulerv1.TimerRef{{
		TenantId: lookup.GetTenantId(), Kind: lookup.GetKind(), Key: lookup.GetKey(), MaxVersion: new(int64(8)),
	}}})
	require.NoError(t, err)
	canceled, err := r.client.GetTimer(ctx, lookup)
	require.NoError(t, err)
	require.Equal(t, schedulerv1.TimerState_TIMER_STATE_CANCELED, canceled.GetState())
	require.Empty(t, canceled.GetPayloadDigest())
	require.Empty(t, canceled.GetFireId())
	require.Nil(t, canceled.GetFireTime())
	require.NotNil(t, canceled.GetEndedTime())
}

func (f *fixture) checkCronPermissions(t *testing.T, r *replica, req *schedulerv1.UpsertCronRequest) {
	t.Helper()
	for _, owner := range []string{"command", "processor", "alarm"} {
		ctx := f.signed(t, owner, principal.TypeService)
		_, err := r.client.UpsertCron(ctx, req)
		require.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), owner)
	}
	_, err := r.client.UpsertCron(t.Context(), req)
	require.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	_, err = r.client.UpsertCron(f.signed(t, "rule", principal.TypeUser), req)
	require.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	for _, caller := range []string{"rule", "alarm", "command"} {
		ctx := f.signed(t, caller, principal.TypeService)
		spoof := &schedulerv1.TimerSpec{
			Kind: "orphan_check", Key: "orphan_check", TenantId: audit.PlatformTenantID, Version: 1, FireTime: timestamppb.Now(),
		}
		_, err = r.client.ScheduleTimers(ctx, &schedulerv1.ScheduleTimersRequest{Timers: []*schedulerv1.TimerSpec{spoof}})
		require.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), caller)
	}
}

func (f *fixture) checkPendingCron(t *testing.T, r *replica, req *schedulerv1.UpsertCronRequest, fire time.Time) string {
	t.Helper()
	ctx := f.signed(t, "rule", principal.TypeService)
	created, err := r.client.UpsertCron(ctx, req)
	require.NoError(t, err)
	require.Equal(t, schedulerv1.CronOutcome_CRON_OUTCOME_CREATED, created.GetOutcome())
	require.Equal(t, req.GetStartTime().AsTime(), created.GetNextFireTime().AsTime())
	k := &schedulerv1.GetCronRequest{TenantId: req.GetTenantId(), Key: req.GetKey()}
	_, err = r.client.GetCron(f.signed(t, "data", principal.TypeService), k)
	require.Equal(t, errorx.CodeNotFound, errorx.CodeOf(err))
	_, err = r.client.GetCron(ctx, &schedulerv1.GetCronRequest{TenantId: idgen.NewString(), Key: req.GetKey()})
	require.Equal(t, errorx.CodeNotFound, errorx.CodeOf(err))
	require.Eventually(t, func() bool {
		return r.metric("iot_scheduler_cron_publish_total", "failed") > 0
	}, 10*time.Second, 50*time.Millisecond)
	p, err := r.client.GetCron(ctx, k)
	require.NoError(t, err)
	require.EqualValues(t, 2, p.GetLastSeq())
	require.EqualValues(t, 1, p.GetSettledSeq())
	require.Equal(t, fire, p.GetPendingFireTime().AsTime())
	require.NotEmpty(t, p.GetPendingId())
	next := proto.CloneOf(req)
	next.RequestId, next.Revision, next.Payload = uuid.NewString(), 2, []byte("new")
	next.StartTime = timestamppb.New(fire.Add(24 * time.Hour))
	changed, err := r.client.UpsertCron(ctx, next)
	require.NoError(t, err)
	require.Equal(t, schedulerv1.CronOutcome_CRON_OUTCOME_REPLACED, changed.GetOutcome())
	next.RequestId, next.Payload = uuid.NewString(), nil
	_, err = r.client.UpsertCron(ctx, next)
	require.True(t, errorx.IsReason(err, "CRON_REVISION_CONFLICT"), "got: %v", err)
	disabled, err := r.client.DisableCron(ctx, &schedulerv1.DisableCronRequest{
		TenantId: req.GetTenantId(), Key: req.GetKey(), MaxRevision: 2, RequestId: uuid.NewString(),
	})
	require.NoError(t, err)
	require.False(t, disabled.GetActive())
	replay, err := r.client.UpsertCron(ctx, req)
	require.NoError(t, err)
	require.True(t, proto.Equal(created, replay))
	got, err := r.client.GetCron(ctx, k)
	require.NoError(t, err)
	require.Equal(t, p.GetPendingId(), got.GetPendingId())
	require.EqualValues(t, 1, got.GetPendingRevision())
	require.Equal(t, schedulerv1.CronState_CRON_STATE_DISABLED, got.GetState())
	return p.GetPendingId()
}

func (f *fixture) checkAckRecovery(t *testing.T, r *replica, stream jetstream.Stream,
	cfg jetstream.StreamConfig, req *schedulerv1.UpsertCronRequest, id string,
) {
	t.Helper()
	ctx := f.signed(t, "rule", principal.TypeService)
	_, err := f.admin.Exec(ctx, "REVOKE INSERT ON cron_occurrence FROM "+f.application)
	require.NoError(t, err)
	_, err = f.js.UpdateStream(ctx, cfg)
	require.NoError(t, err)
	subject := mq.TimerSubject("rule", "cron")
	require.Eventually(t, func() bool {
		msg, err := stream.GetLastMsgForSubject(ctx, subject)
		return err == nil && msg.Header.Get(mq.HeaderID) == id
	}, 15*time.Second, 50*time.Millisecond)
	msg, err := stream.GetLastMsgForSubject(ctx, subject)
	require.NoError(t, err)
	var event eventv1.TimerFired
	require.NoError(t, proto.Unmarshal(msg.Data, &event))
	require.Equal(t, id, event.GetOccurrenceId())
	require.Equal(t, id, event.GetFireId())
	require.EqualValues(t, 1, event.GetCronRevision())
	require.EqualValues(t, 2, event.GetOccurrenceSeq())
	require.Equal(t, event.GetVersion(), event.GetOccurrenceSeq())
	require.Equal(t, req.GetPayload(), event.GetPayload())
	require.Eventually(t, func() bool {
		return r.metric("iot_scheduler_cron_publish_total", "duplicate") > 0
	}, 10*time.Second, 50*time.Millisecond)
	k := &schedulerv1.GetCronRequest{TenantId: req.GetTenantId(), Key: req.GetKey()}
	plan, err := r.client.GetCron(ctx, k)
	require.NoError(t, err)
	require.Equal(t, id, plan.GetPendingId())
	require.EqualValues(t, 1, plan.GetSettledSeq())
	_, err = f.admin.Exec(ctx, "GRANT INSERT ON cron_occurrence TO "+f.application)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		p, err := r.client.GetCron(ctx, k)
		return err == nil && p.GetPendingId() == "" && p.GetSettledSeq() == 2
	}, 15*time.Second, 50*time.Millisecond)
	var held int64
	require.NoError(t, f.admin.QueryRow(ctx, "SELECT held FROM cron_capacity WHERE tenant_id=$1", k.GetTenantId()).Scan(&held))
	require.Zero(t, held)
}

func (f *fixture) checkCronLedger(t *testing.T, r *replica, req *schedulerv1.UpsertCronRequest, id string) {
	t.Helper()
	ctx := f.signed(t, "rule", principal.TypeService)
	query := &schedulerv1.ListCronOccurrencesRequest{TenantId: req.GetTenantId(), Key: req.GetKey(), PageSize: 1}
	p, err := r.client.ListCronOccurrences(ctx, query)
	require.NoError(t, err)
	require.EqualValues(t, 2, p.GetThroughSeq())
	require.Len(t, p.GetOccurrences(), 1)
	require.Equal(t, schedulerv1.CronGap_REASON_COALESCED, p.GetOccurrences()[0].GetGap().GetReason())
	require.False(t, p.GetTruncated())
	require.NotEmpty(t, p.GetNextPageToken())
	query.PageToken = p.GetNextPageToken() + "x"
	_, err = r.client.ListCronOccurrences(ctx, query)
	require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	query.PageToken = p.GetNextPageToken()
	_, err = r.client.ListCronOccurrences(f.signed(t, "data", principal.TypeService), query)
	require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	p, err = r.client.ListCronOccurrences(ctx, query)
	require.NoError(t, err)
	require.Empty(t, p.GetNextPageToken())
	require.Len(t, p.GetOccurrences(), 1)
	require.Equal(t, id, p.GetOccurrences()[0].GetPublished().GetOccurrenceId())
	require.EqualValues(t, 1, p.GetOccurrences()[0].GetCronRevision())
	query.PageToken, query.AfterSeq = "", 3
	_, err = r.client.ListCronOccurrences(ctx, query)
	require.True(t, errorx.IsReason(err, errorx.ReasonConflict))
	_, err = f.admin.Exec(ctx, "DELETE FROM cron_occurrence WHERE id=$1", id)
	require.NoError(t, err)
	query.AfterSeq = 1
	p, err = r.client.ListCronOccurrences(ctx, query)
	require.NoError(t, err)
	require.Empty(t, p.GetOccurrences())
	require.True(t, p.GetTruncated())
	require.EqualValues(t, 2, p.GetMissingRanges()[0].GetStartSeq())
	require.EqualValues(t, 2, p.GetMissingRanges()[0].GetEndSeq())
}

func (f *fixture) checkSystemChecks(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	f.cfg.Cron.SystemChecksEnabled = true
	r := f.start(t, "checks")
	require.Eventually(t, func() bool {
		var count int
		return f.admin.QueryRow(ctx, `SELECT count(id) FROM cron_schedule WHERE origin='system'
		   AND tenant_id=$1 AND state='active' AND payload=''::bytea`, audit.PlatformTenantID).Scan(&count) == nil && count == 4
	}, 16*time.Second, 100*time.Millisecond)
	r.stop(t)
	f.cfg.Cron.SystemChecksEnabled = false
	f.cfg.Cron.SystemChecksRevision++
	closed := f.start(t, "off")
	require.Eventually(t, func() bool {
		var count int
		return f.admin.QueryRow(ctx, `SELECT count(id) FROM cron_schedule WHERE origin='system'
		   AND tenant_id=$1 AND state='disabled' AND revision=2`, audit.PlatformTenantID).Scan(&count) == nil && count == 4
	}, 16*time.Second, 100*time.Millisecond)
	closed.stop(t)
}
