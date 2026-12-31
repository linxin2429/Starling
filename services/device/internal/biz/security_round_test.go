package biz

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

type roundFixture struct {
	Transactor
	tenant   uuid.UUID
	failure  string
	rollback bool
	audit    AuditEntry
	metrics  []bool
	pageSize int
}

func (f *roundFixture) fail(name string) error {
	if f.failure == name {
		return ErrUnavailable
	}
	return nil
}

func (f *roundFixture) InTx(ctx context.Context, tenant uuid.UUID, fn func(context.Context) error) error {
	if tenant != PlatformTenantID && f.rollback {
		f.rollback = false
		if err := fn(ctx); err != nil {
			return err
		}
	}
	return fn(ctx)
}

func (f *roundFixture) Record(_ context.Context, entries ...AuditEntry) error {
	f.audit = entries[0]
	return f.fail("audit")
}

func (f *roundFixture) Candidates(_ context.Context, _ SecurityScan, _ uuid.UUID, limit int) ([]SecurityCandidate, error) {
	f.pageSize = limit
	return []SecurityCandidate{{TenantID: f.tenant, MQTT: true, Quota: true, PurgeSamples: true, PurgeScope: true}}, f.fail("list")
}

func (f *roundFixture) AcceptWindow(context.Context, SecurityWindow) (bool, error) {
	return false, errors.New("未使用")
}

func (f *roundFixture) RecentWindows(_ context.Context, _ uuid.UUID, end time.Time) ([]SecurityWindow, error) {
	return []SecurityWindow{{BootID: f.tenant, End: end, Complete: true}}, f.fail("windows")
}

func (f *roundFixture) DeviceUsage(context.Context, uuid.UUID) (int64, bool, error) {
	return 90, true, f.fail("usage")
}

func (f *roundFixture) AppendSample(context.Context, uuid.UUID, SecuritySample) (bool, error) {
	return true, f.fail("insert")
}

func (f *roundFixture) PurgeSamples(context.Context, uuid.UUID, time.Time) (int64, error) {
	return 2, f.fail("samples")
}

func (f *roundFixture) PurgeScope(context.Context, uuid.UUID, time.Time) (int64, error) {
	return 1, f.fail("scope")
}

func (f *roundFixture) SecurityWindow(complete bool) { f.metrics = append(f.metrics, complete) }

func (f *roundFixture) limits(context.Context, []uuid.UUID) (map[uuid.UUID]int64, error) {
	if f.failure == "missing" {
		return nil, nil
	}
	if err := f.fail("limits"); err != nil {
		return nil, err
	}
	return map[uuid.UUID]int64{f.tenant: 100}, nil
}

func TestSecurityRound(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, failure    string
		samples, deleted int64
	}{
		{"retry", "", 3, 3},
		{"candidates", "list", 0, 0},
		{"missing", "missing", 2, 3},
		{"iam_failure", "limits", 2, 3},
		{"windows", "windows", 0, 3},
		{"usage", "usage", 0, 3},
		{"append", "insert", 0, 3},
		{"purge_samples", "samples", 3, 0},
		{"purge_scope", "scope", 3, 0},
		{"no_audit", "audit", 3, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := &roundFixture{tenant: idgen.New(), failure: tc.failure, rollback: true}
			u := NewSecurityUsecase(SecurityDeps{
				Clock: clock.NewFake(time.Date(2026, 12, 27, 3, 0, 30, 0, time.UTC)),
				Tx:    f, Repo: f, Candidates: f, Metrics: f, Auditor: f, Limits: f.limits,
			})
			err := u.RunOnce(t.Context())
			require.Equal(t, 100, f.pageSize, "IAM 每次批查最多接受 100 个租户")
			if tc.failure == "" || tc.failure == "missing" {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, ErrUnavailable)
			}
			require.Equal(t, PlatformTenantID, f.audit.TenantID)
			audit := f.audit.New.(*SecurityAudit)
			if tc.failure == "limits" {
				require.Equal(t, 1, audit.Failed)
				require.Equal(t, "SECURITY_COLLECTION_FAILED", f.audit.ErrorReason)
			}
			assert.Equal(t, tc.samples, audit.Samples)
			assert.Equal(t, tc.deleted, audit.Deleted)
			if tc.samples == 0 {
				assert.Empty(t, f.metrics)
			} else {
				assert.Equal(t, []bool{false}, f.metrics)
			}
		})
	}
}

type quotaPages struct {
	*roundFixture
	after   uuid.UUID
	rows    []SecurityCandidate
	queries [][]uuid.UUID
	sampled map[uuid.UUID]int64
}

func (p *quotaPages) Candidates(_ context.Context, _ SecurityScan, after uuid.UUID, limit int) ([]SecurityCandidate, error) {
	if after != p.after {
		return nil, errors.New("翻页游标错误")
	}
	n := min(limit, len(p.rows))
	if n > 0 {
		p.after = p.rows[n-1].TenantID
	}
	rows := p.rows[:n]
	p.rows = p.rows[n:]
	return rows, nil
}

func (p *quotaPages) AppendSample(_ context.Context, id uuid.UUID, s SecuritySample) (bool, error) {
	if s.Kind == SecurityQuota {
		p.sampled[id] = *s.Limit
	}
	return true, nil
}

func TestDeviceQuotaPages(t *testing.T) {
	t.Parallel()
	p := &quotaPages{roundFixture: &roundFixture{rollback: true}, sampled: make(map[uuid.UUID]int64)}
	ids := make([]uuid.UUID, 101)
	for i := range ids {
		ids[i] = idgen.New()
		p.rows = append(p.rows, SecurityCandidate{TenantID: ids[i], Quota: i != 0})
	}
	u := NewSecurityUsecase(SecurityDeps{
		Tx: p, Repo: p, Candidates: p, Metrics: p, Auditor: p,
		Clock: clock.NewFake(time.Date(2026, 12, 31, 1, 0, 30, 0, time.UTC)),
		Limits: func(_ context.Context, batch []uuid.UUID) (map[uuid.UUID]int64, error) {
			p.queries = append(p.queries, batch)
			if len(p.queries) == 1 {
				return map[uuid.UUID]int64{ids[1]: 102, ids[99]: 990}, nil
			}
			return map[uuid.UUID]int64{ids[100]: 1001}, nil
		},
	})
	require.NoError(t, u.RunOnce(t.Context()))
	require.Equal(t, [][]uuid.UUID{ids[1:100], ids[100:]}, p.queries)
	require.Equal(t, map[uuid.UUID]int64{ids[1]: 102, ids[99]: 990, ids[100]: 1001}, p.sampled)
	require.EqualValues(t, 3, p.audit.New.(*SecurityAudit).Samples)
}

func TestQuotaTimeoutLeavesRoomForMQTT(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(SecurityDelay)
		p := &quotaPages{roundFixture: &roundFixture{}, sampled: make(map[uuid.UUID]int64)}
		for i := range 1501 {
			p.rows = append(p.rows, SecurityCandidate{
				TenantID: idgen.New(), Quota: true, MQTT: i == 1500, PurgeScope: i == 1500,
			})
		}
		calls := 0
		u := NewSecurityUsecase(SecurityDeps{
			Tx: p, Repo: p, Candidates: p, Metrics: p, Auditor: p, Clock: clock.Real(),
			Limits: func(ctx context.Context, _ []uuid.UUID) (map[uuid.UUID]int64, error) {
				calls++
				ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
				defer cancel()
				<-ctx.Done()
				return nil, ctx.Err()
			},
		})
		ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
		defer cancel()
		require.ErrorIs(t, u.RunOnce(ctx), context.DeadlineExceeded)
		stats := p.audit.New.(*SecurityAudit)
		require.Equal(t, 1501, stats.Tenants)
		require.Equal(t, stats.Tenants, stats.Failed)
		require.EqualValues(t, 2, stats.Samples)
		require.EqualValues(t, 1, stats.Deleted)
		require.Empty(t, p.sampled)
		require.Equal(t, 4, calls)
		require.Equal(t, 10*time.Second, stats.Finished.Sub(stats.Started))
	})
}
