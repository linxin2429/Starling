package biz_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/biz/mock"
)

type sampleFixture struct {
	tx                          *fakeTx
	tenants                     *mock.MockTenantReader
	events                      *recordingEvents
	end                         time.Time
	sampler                     biz.SecuritySampler
	results                     []string
	failTenant                  uuid.UUID
	countErr, saveErr, purgeErr error
	duplicate                   bool
	guards                      int
	fenced                      bool
	counted, purged             []uuid.UUID
}

func newSampleFixture(t *testing.T, ids ...uuid.UUID) *sampleFixture {
	t.Helper()
	e := &sampleFixture{
		tx: &fakeTx{}, events: &recordingEvents{},
		tenants: mock.NewMockTenantReader(gomock.NewController(t)),
		end:     time.Date(2026, 12, 7, 5, 0, 0, 0, time.UTC),
	}
	e.tenants.EXPECT().ListTenantIDs(gomock.Any(), uuid.Nil, 500).Return(ids, nil)
	clk := clock.NewFake(e.end.Add(30 * time.Second).In(time.FixedZone("UTC+8", 8*60*60)))
	e.sampler = biz.SecuritySampler{
		Tx: e.tx, Tenants: e.tenants, Repo: e, Events: e.events, Metrics: e, Clock: clk, IDs: &seqIDs{},
	}
	return e
}

func (e *sampleFixture) guard(context.Context) error {
	e.guards++
	if e.fenced {
		return context.Canceled
	}
	return nil
}

func (e *sampleFixture) SecuritySampled(result string) {
	e.results = append(e.results, result)
}

func (e *sampleFixture) CountLoginFailures(_ context.Context, tid uuid.UUID, start, end time.Time) (int64, error) {
	if end != e.end || start != end.Add(-time.Minute) {
		return 0, errors.New("未按 UTC 分钟封桶")
	}
	e.counted = append(e.counted, tid)
	if tid == e.failTenant {
		return 0, e.countErr
	}
	return 51, nil
}

func (e *sampleFixture) SaveLoginSample(context.Context, uuid.UUID, biz.LoginSecuritySample) (bool, error) {
	return !e.duplicate, e.saveErr
}

func (e *sampleFixture) PurgeLoginSamples(_ context.Context, tid uuid.UUID, before time.Time) (int64, error) {
	if before != e.end.Add(-30*24*time.Hour) {
		return 0, errors.New("保留周期错误")
	}
	e.purged = append(e.purged, tid)
	return 3, e.purgeErr
}

func TestLoginSecuritySamples(t *testing.T) {
	t.Parallel()
	newID, other, disabled := uuid.New(), uuid.New(), uuid.New()
	e := newSampleFixture(t, tenantA, newID, other, disabled)
	for _, tenant := range []*biz.Tenant{
		{ID: tenantA, State: biz.TenantActive},
		{ID: newID, State: biz.TenantActive, CreatedAt: e.end.Add(-time.Second)},
		{ID: other, State: biz.TenantActive, CreatedAt: e.end.Add(-time.Minute)},
		{ID: disabled, State: biz.TenantDisabled},
	} {
		e.tenants.EXPECT().GetTenant(gomock.Any(), tenant.ID).Return(tenant, nil)
	}
	e.failTenant = tenantA
	e.countErr = errors.New("聚合异常")
	stats, err := e.sampler.RunOnce(t.Context(), e.guard)
	require.ErrorIs(t, err, e.countErr)
	assert.Equal(t, 8, e.guards)
	assert.Equal(t, biz.SecuritySampleStats{
		WindowEnd: e.end, Sampled: 1, Skipped: 2, Failed: 1, Deleted: 9,
	}, stats)
	assert.Equal(t, []string{"error", "skipped", "sampled", "skipped"}, e.results)
	assert.Equal(t, []uuid.UUID{tenantA, other}, e.counted)
	assert.Equal(t, []uuid.UUID{newID, other, disabled}, e.purged)
	require.Len(t, e.events.events, 1)
	event := e.events.events[0]
	assert.NotEqual(t, uuid.Nil, event.ID)
	assert.Equal(t, biz.SystemActor("iam"), event.Actor)
	assert.Equal(t, other, event.TenantID)
	assert.Equal(t, other.String(), event.AggregateID)
	assert.Equal(t, biz.LoginSecuritySample{
		TenantID: other, WindowStart: e.end.Add(-time.Minute), WindowEnd: e.end, Failures: 51,
	}, event.Payload)
}

func TestLoginSecuritySamplingFailures(t *testing.T) {
	t.Parallel()
	boom := errors.New("异常")
	for _, tc := range []struct {
		name    string
		prepare func(e *sampleFixture)
		want    error
		result  string
	}{
		{"租户缺失", func(*sampleFixture) {}, biz.ErrTenantNotFound, "error"},
		{"读取失败", func(*sampleFixture) {}, boom, "error"},
		{"重复", func(e *sampleFixture) { e.duplicate = true }, nil, "duplicate"},
		{"登记失败", func(e *sampleFixture) { e.saveErr = boom }, boom, "error"},
		{"outbox 失败", func(e *sampleFixture) { e.events.err = boom }, boom, "error"},
		{"清理失败", func(e *sampleFixture) { e.purgeErr = boom }, boom, "error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newSampleFixture(t, tenantA)
			tc.prepare(e)
			tenant := &biz.Tenant{ID: tenantA, State: biz.TenantActive}
			var readErr error
			switch tc.name {
			case "租户缺失":
				tenant.ID = uuid.New()
			case "读取失败":
				readErr = boom
			}
			e.tenants.EXPECT().GetTenant(gomock.Any(), tenantA).Return(tenant, readErr)
			stats, err := e.sampler.RunOnce(t.Context(), e.guard)
			require.ErrorIs(t, err, tc.want)
			assert.Equal(t, []string{tc.result}, e.results)
			if tc.name == "清理失败" {
				assert.Equal(t, biz.SecuritySampleStats{WindowEnd: e.end, Sampled: 1, Failed: 1}, stats)
				assert.Len(t, e.events.events, 1, "清理不应回滚已确认的样本")
			} else {
				assert.Empty(t, e.events.events)
			}
		})
	}
	e := newSampleFixture(t, tenantA)
	e.fenced = true
	stats, err := e.sampler.RunOnce(t.Context(), e.guard)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, biz.SecuritySampleStats{WindowEnd: e.end}, stats)
	assert.Empty(t, e.tx.tenants)
	assert.Empty(t, e.results)
}

func TestLoginSecurityInterrupted(t *testing.T) {
	t.Parallel()
	lost := errors.New("失去租约")
	e := newSampleFixture(t, tenantA)
	e.tenants.EXPECT().GetTenant(gomock.Any(), tenantA).Return(&biz.Tenant{ID: tenantA, State: biz.TenantActive}, nil)
	stats, err := e.sampler.RunOnce(t.Context(), func(context.Context) error {
		e.guards++
		if e.guards > 1 {
			return lost
		}
		return nil
	})
	require.ErrorIs(t, err, lost)
	require.Equal(t, biz.SecuritySampleStats{WindowEnd: e.end, Sampled: 1}, stats)
	require.Len(t, e.events.events, 1)
	require.Empty(t, e.purged)
	require.Equal(t, []string{"sampled"}, e.results)

	for _, fenced := range []bool{false, true} {
		empty := newSampleFixture(t)
		empty.fenced = fenced
		stats, err := empty.sampler.RunOnce(t.Context(), empty.guard)
		if fenced {
			require.ErrorIs(t, err, context.Canceled)
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, biz.SecuritySampleStats{WindowEnd: e.end}, stats)
		require.Empty(t, empty.events.events)
		require.Empty(t, empty.tx.tenants)
		require.Equal(t, 1, empty.guards)
	}
}
