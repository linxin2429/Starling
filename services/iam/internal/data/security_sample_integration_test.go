//go:build integration

package data_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

type failedSamplePublisher struct{ err error }

func (p failedSamplePublisher) Publish(context.Context, ...biz.Event) error { return p.err }

func TestSecuritySampleTransaction(t *testing.T) {
	e := newEnv(t)
	tid := e.d.CreateTenant(t, testutil.TenantSpec{})
	other := e.d.CreateTenant(t, testutil.TenantSpec{})
	start := clock.Real().Now().UTC().Truncate(time.Hour)
	// 固定在已预建分区内，第二个租户在采样窗口之后才创建。
	require.NoError(t, e.d.App.Conn(t.Context()).Exec(`UPDATE tenant SET created_at = ?, updated_at = ?,
 updated_by = 'system:test' WHERE id = ?`, start, start, tid).Error)
	require.NoError(t, e.d.App.Conn(t.Context()).Exec(`UPDATE tenant SET created_at = ?, updated_at = ?,
 updated_by = 'system:test' WHERE id = ?`, start.Add(time.Hour), start.Add(time.Hour), other).Error)
	counts := []int64{50, 50, 24, 24, 24, 0}
	seedLoginWindows(t, e, tid, start, counts)
	repo := data.NewSecuritySampleRepo(e.data)
	expected := errors.New("outbox 写入失败")
	sampler := biz.SecuritySampler{
		Tx: e.tx, Repo: repo, Tenants: data.NewTenantReader(e.data), Clock: e.clk, IDs: idgen.V7{},
		Events: failedSamplePublisher{err: expected},
	}
	guard := func(context.Context) error { return nil }
	e.clk.Set(start.Add(time.Minute + biz.SecurityWindowDelay))
	stats, err := sampler.RunOnce(t.Context(), guard)
	require.ErrorIs(t, err, expected)
	require.Equal(t, biz.SecuritySampleStats{WindowEnd: start.Add(time.Minute), Failed: 1, Skipped: 1}, stats)
	assert.Empty(t, e.outboxSubjects(t))
	sampler.Events = e.events
	for i := range counts {
		e.clk.Set(start.Add(time.Duration(i+1)*time.Minute + biz.SecurityWindowDelay))
		stats, err := sampler.RunOnce(t.Context(), guard)
		require.NoError(t, err)
		end := start.Add(time.Duration(i+1) * time.Minute)
		require.Equal(t, biz.SecuritySampleStats{WindowEnd: end, Sampled: 1, Skipped: 1}, stats)
		stats, err = sampler.RunOnce(t.Context(), guard)
		require.NoError(t, err)
		require.Equal(t, biz.SecuritySampleStats{WindowEnd: end, Duplicate: 1, Skipped: 1}, stats)
	}
	verifySampleEvents(t, e, tid, start, counts)
	require.NoError(t, e.tx.InTx(t.Context(), other, func(ctx context.Context) error {
		var n int64
		require.NoError(t, e.d.App.Conn(ctx).Raw("SELECT count(*) FROM security_sample WHERE tenant_id = ?", tid).Row().Scan(&n))
		assert.Zero(t, n)
		return nil
	}))
	require.NoError(t, e.tx.InTx(t.Context(), tid, func(ctx context.Context) error {
		now := e.clk.Now()
		deleted, err := repo.PurgeLoginSamples(ctx, tid, now.Add(-biz.SecurityRetention))
		require.NoError(t, err)
		require.Zero(t, deleted)
		deleted, err = repo.PurgeLoginSamples(ctx, tid, now.Add(time.Hour))
		require.NoError(t, err)
		require.EqualValues(t, len(counts), deleted)
		var n int64
		require.NoError(t, e.d.App.Conn(ctx).Raw("SELECT count(*) FROM security_sample WHERE tenant_id = ?", tid).Row().Scan(&n))
		assert.Zero(t, n)
		return nil
	}))
}

func seedLoginWindows(t *testing.T, e *env, tid uuid.UUID, start time.Time, counts []int64) {
	t.Helper()
	w := data.NewLoginLogWriter(e.data)
	require.NoError(t, e.tx.InTx(t.Context(), tid, func(ctx context.Context) error {
		for i, n := range counts {
			at := start.Add(time.Duration(i) * time.Minute)
			entry := biz.LoginLogEntry{
				TenantID: tid, Username: "security-fixture", Event: biz.LoginEventLogin,
				FailureReason: biz.LoginFailBadCredentials, At: at, By: "system:iam",
			}
			for range n {
				require.NoError(t, w.WriteLoginLog(ctx, entry))
			}
			// 成功、未知租户、限流、依赖错误、改密拒绝不计入本租户失败桶。
			entry.Succeeded = true
			require.NoError(t, w.WriteLoginLog(ctx, entry))
			entry.Succeeded = false
			entry.AttemptedTenantCode = new("unassigned")
			require.NoError(t, w.WriteLoginLog(ctx, entry))
			entry.AttemptedTenantCode = nil
			for _, reason := range []string{"rate_limited", "unavailable", biz.LoginFailPasswordExpired} {
				entry.FailureReason = reason
				require.NoError(t, w.WriteLoginLog(ctx, entry))
			}
			entry.Event = biz.LoginEventChangeExpiredPassword
			entry.FailureReason = biz.LoginFailBadCredentials
			require.NoError(t, w.WriteLoginLog(ctx, entry))
		}
		return nil
	}))
}

func verifySampleEvents(t *testing.T, e *env, tid uuid.UUID, start time.Time, counts []int64) {
	t.Helper()
	require.Len(t, e.outboxSubjects(t), len(counts))
	require.NoError(t, e.tx.InTx(t.Context(), tid, func(ctx context.Context) error {
		var rows []struct {
			EventID uuid.UUID `gorm:"column:event_id"`
			Value   int64     `gorm:"column:value"`
			Payload []byte    `gorm:"column:payload"`
		}
		require.NoError(t, e.d.App.Conn(ctx).Raw(`SELECT s.event_id, s.value, o.payload
 FROM security_sample s JOIN mq_outbox o ON s.event_id = o.id AND s.tenant_id = o.tenant_id
 WHERE s.tenant_id = ? AND o.subject = 'dom.iam.security.sampled' AND o.ce_type = 'iot.iam.security.sampled.v1'
 ORDER BY s.window_end`, tid).Scan(&rows).Error)
		require.Len(t, rows, len(counts))
		for i, row := range rows {
			ev := &eventv1.DomainEvent{}
			require.NoError(t, proto.Unmarshal(row.Payload, ev))
			assert.Equal(t, row.EventID.String(), ev.GetId())
			assert.Equal(t, "security", ev.GetAggregateType())
			assert.Equal(t, tid.String(), ev.GetAggregateId())
			assert.Zero(t, ev.GetAggregateVersion())
			assert.Equal(t, commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE, ev.GetActor().GetType())
			assert.Equal(t, "iam", ev.GetActor().GetId())
			sample := &eventv1.SecuritySample{}
			require.NoError(t, ev.GetPayload().UnmarshalTo(sample))
			assert.Equal(t, eventv1.SecuritySample_KIND_AUTH_FAILURE, sample.GetKind())
			assert.Equal(t, eventv1.SecuritySample_SCOPE_IAM, sample.GetScope())
			assert.Equal(t, tid.String(), sample.GetSubjectId())
			assert.Equal(t, start.Add(time.Duration(i)*time.Minute), sample.GetWindowStart().AsTime())
			assert.Equal(t, start.Add(time.Duration(i+1)*time.Minute), sample.GetWindowEnd().AsTime())
			assert.Equal(t, counts[i], row.Value)
			require.NotNil(t, sample.Value)
			assert.Equal(t, counts[i], sample.GetValue())
			assert.True(t, sample.GetComplete())
			assert.False(t, sample.GetResolved())
			assert.Nil(t, sample.Limit)
			assert.NotContains(t, string(row.Payload), "security-fixture")
		}
		return nil
	}))
}

type sampleMetrics []string

func (m *sampleMetrics) SecuritySampled(result string) { *m = append(*m, result) }

func TestSecuritySampleRequiresPartition(t *testing.T) {
	e := newEnv(t)
	tid := e.d.CreateTenant(t, testutil.TenantSpec{})
	now := clock.Real().Now().UTC()
	month := time.Date(now.Year(), now.Month()+1, 1, 0, 0, 0, 0, time.UTC)
	start := month.Add(-time.Minute)
	require.NoError(t, e.d.App.Conn(t.Context()).Exec(`UPDATE tenant SET created_at = ?, updated_at = ?,
 updated_by = 'system:test' WHERE id = ?`, start, start, tid).Error)
	repo := data.NewSecuritySampleRepo(e.data)
	var results sampleMetrics
	sampler := biz.SecuritySampler{
		Tx: e.tx, Repo: repo, Tenants: data.NewTenantReader(e.data), Clock: e.clk, IDs: idgen.V7{},
		Events: e.events, Metrics: &results,
	}
	run := func(at time.Time, outcome string) {
		t.Helper()
		e.clk.Set(at.Add(time.Minute + biz.SecurityWindowDelay))
		_, err := sampler.RunOnce(t.Context(), func(context.Context) error { return nil })
		if outcome == "error" {
			require.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, sampleMetrics{outcome}, results)
		results = nil
	}
	name := db.PartitionName(data.TableLoginLog, month)
	ddl := func(sql string) {
		t.Helper()
		require.NoError(t, e.d.Migrator.Gorm().WithContext(t.Context()).Exec(sql).Error)
	}
	detach := "ALTER TABLE login_log DETACH PARTITION " + name
	attach := func(lower time.Time) {
		ddl(fmt.Sprintf("ALTER TABLE login_log ATTACH PARTITION %s FOR VALUES FROM ('%s') TO ('%s')",
			name, lower.Format(time.RFC3339), month.AddDate(0, 1, 0).Format(time.RFC3339)))
	}
	ddl(detach)
	run(start, "sampled") // 月末的闭开窗口只要求上月分区。
	run(month, "error")   // 存在同名表，但已分离。
	attach(month.Add(time.Minute))
	run(month, "error") // 同名分区已挂接，但边界不覆盖月初。
	ddl(detach)
	ddl("ALTER TABLE " + name + " RENAME TO detached_login")
	run(month, "error") // 缺少月分区。
	verifySampleEvents(t, e, tid, start, []int64{0})
	ddl("ALTER TABLE detached_login RENAME TO " + name)
	attach(month)
	run(month, "sampled")
	run(month, "duplicate")
	verifySampleEvents(t, e, tid, start, []int64{0, 0})
	require.NoError(t, e.tx.InTx(t.Context(), tid, func(ctx context.Context) error {
		// 数据库会话不在 UTC 时，窗口和分区仍以 UTC 自然月为准。
		require.NoError(t, e.d.App.Conn(ctx).Exec("SET LOCAL TIME ZONE 'Asia/Shanghai'").Error)
		n, err := repo.CountLoginFailures(ctx, tid, start, month)
		require.NoError(t, err)
		require.Zero(t, n)
		_, err = repo.CountLoginFailures(ctx, tid, start, month.Add(time.Minute))
		require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
		return nil
	}))
}
