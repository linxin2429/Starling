//go:build integration

package data

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

// 设备缺口的界限保留 30 天，到期后按租户删除，不影响其他租户。
func TestCleanDeviceGap(t *testing.T) {
	t.Parallel()
	pools := testkit.Open(t)
	at := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	s := &Store{DB: pools.App, Clock: clock.NewFake(at)}
	tenant, other := idgen.NewString(), idgen.NewString()
	keep := at.Add(-30 * 24 * time.Hour)
	for _, row := range []struct {
		tenant string
		end    time.Time
	}{{tenant, keep.Add(-time.Microsecond)}, {tenant, keep}, {other, keep.Add(-time.Hour)}} {
		require.NoError(t, s.InTx(t.Context(), row.tenant, func(ctx context.Context) error {
			return changed(s.DB.Conn(ctx).Exec(`INSERT INTO rule_device_gap
 (id,tenant_id,device_id,gap_end,reason,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,'DEAD_LETTER',?,?,?,?)`, idgen.New(), row.tenant, idgen.New(), row.end, at, at, system, system))
		}))
	}
	require.NoError(t, s.Clean(t.Context(), tenant, at))
	left := func(tenant string) (ends []time.Time) {
		t.Helper()
		require.NoError(t, s.InTx(t.Context(), tenant, func(ctx context.Context) error {
			return s.DB.Conn(ctx).Raw("SELECT gap_end FROM rule_device_gap WHERE tenant_id=?", tenant).Scan(&ends).Error
		}))
		return ends
	}
	ends := left(tenant)
	require.Len(t, ends, 1)
	require.True(t, ends[0].Equal(keep))
	require.Len(t, left(other), 1)
}

// 清理已经选中一行，等待行锁期间这台设备又丢了上报。删除前要按提交后的界限重新判断，否则会漏掉刚登记的缺口。
func TestCleanKeepsRenewedGap(t *testing.T) {
	t.Parallel()
	pools := testkit.Open(t)
	at := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	s := &Store{DB: pools.App, Clock: clock.NewFake(at)}
	tenant := idgen.NewString()
	require.NoError(t, s.InTx(t.Context(), tenant, func(ctx context.Context) error {
		return changed(s.DB.Conn(ctx).Exec(`INSERT INTO rule_device_gap
 (id,tenant_id,device_id,gap_end,reason,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,'DEAD_LETTER',?,?,?,?)`, idgen.New(), tenant, idgen.New(), at.AddDate(0, -2, 0), at, at, system, system))
	}))
	var group errgroup.Group
	clean := func() error { return s.Clean(t.Context(), tenant, at) }
	require.NoError(t, s.InTx(t.Context(), tenant, func(ctx context.Context) error {
		conn := s.DB.Conn(ctx)
		if err := changed(conn.Exec("UPDATE rule_device_gap SET gap_end=? WHERE tenant_id=?", at, tenant)); err != nil {
			return err
		}
		group.Go(clean)
		require.Eventually(t, func() bool {
			var blocked bool
			err := conn.Raw(`SELECT EXISTS(SELECT 1 FROM pg_locks
 WHERE NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`).Scan(&blocked).Error
			return err == nil && blocked
		}, 10*time.Second, 10*time.Millisecond)
		return nil
	}))
	require.NoError(t, group.Wait())
	var end time.Time
	require.NoError(t, s.InTx(t.Context(), tenant, func(ctx context.Context) error {
		return s.DB.Conn(ctx).Raw("SELECT gap_end FROM rule_device_gap WHERE tenant_id=?", tenant).Scan(&end).Error
	}))
	require.True(t, end.Equal(at))
}
