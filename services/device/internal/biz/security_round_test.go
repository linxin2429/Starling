package biz

import (
	"context"
	"errors"
	"testing"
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

func (f *roundFixture) Candidates(context.Context, SecurityScan, uuid.UUID, int) ([]SecurityCandidate, error) {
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

func TestSecurityRound(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, failure    string
		samples, deleted int64
	}{
		{"retry", "", 3, 3},
		{"candidates", "list", 0, 0},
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
				Tx:    f, Repo: f, Candidates: f, Metrics: f, Auditor: f, QuotaLimit: 100,
			})
			err := u.RunOnce(t.Context())
			if tc.failure == "" {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, ErrUnavailable)
			}
			require.Equal(t, PlatformTenantID, f.audit.TenantID)
			audit := f.audit.New.(*SecurityAudit)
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
