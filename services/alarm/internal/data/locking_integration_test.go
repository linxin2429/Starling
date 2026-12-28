//go:build integration

package data_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/data"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

// 通过 PG 锁等待图确认后发事务已建立语句快照，不按机器速度猜测事务交错时机。
func blockedBy(ctx context.Context, t *testing.T, r *data.Repository, start <-chan int) {
	t.Helper()
	var pid int
	select {
	case pid = <-start:
	case <-t.Context().Done():
		t.Fatal("未取得并发事务标识")
	case <-clock.Real().After(10 * time.Second):
		t.Fatal("并发事务未启动")
	}
	require.Eventually(t, func() bool {
		var waiting bool
		err := r.App.Conn(ctx).Raw("SELECT pg_backend_pid()=ANY(pg_blocking_pids(?))", pid).Row().Scan(&waiting)
		return err == nil && waiting
	}, 5*time.Second, 10*time.Millisecond)
}

func transactionID(ctx context.Context, r *data.Repository, start chan<- int) error {
	var pid int
	err := r.App.Conn(ctx).Raw("SELECT pg_backend_pid()").Row().Scan(&pid)
	if err == nil {
		start <- pid
	}
	return err
}

func testCountRace(t *testing.T, pg *pkgtest.Postgres) {
	f, r := setup(t, pg)
	ctx := f.Context(t)
	f.Engine.Push = nil
	p := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
	id := f.Apply(t, f.Signal(p, 1, biz.Raise)).AlarmID
	f.Clock.Advance(time.Second)
	s := f.Signal(p, 2, biz.Raise)
	group, root := errgroup.WithContext(ctx)
	start := make(chan int, 1)
	err := r.InTx(ctx, p.TenantID, func(tx context.Context) error {
		var candidate string
		q := r.App.Conn(tx).Raw("SELECT id FROM alarm_candidate WHERE tenant_id=? AND alarm_id=?", p.TenantID, id)
		if err := q.Row().Scan(&candidate); err != nil {
			return err
		}
		if _, err := r.Incident(tx, id, biz.Exclusive); err != nil {
			return err
		}
		group.Go(func() error {
			return r.InTx(root, p.TenantID, func(tx context.Context) error {
				if err := transactionID(tx, r, start); err != nil {
					return err
				}
				rows, err := r.LockMembers(tx, []string{candidate})
				if err != nil {
					return err
				}
				if len(rows) != 1 || rows[0].Incident.HitCount != 2 {
					return biz.ErrHistory
				}
				i := rows[0].Incident
				i.DisplayRevision++
				i.Revision++
				return r.SaveIncident(tx, i, biz.Resumed)
			})
		})
		blockedBy(tx, t, r, start)
		_, err := f.Engine.Apply(tx, f.Command(s.ActionID, "signal", "apply"), s)
		return err
	})
	testutil.OK(t, err)
	testutil.OK(t, group.Wait())
	current, err := f.Engine.Alarm(ctx, f.Command(id, "alarm", "read"))
	testutil.OK(t, err)
	require.Equal(t, int64(2), current.HitCount)
	require.Equal(t, int64(3), current.DisplayRevision)
	require.Equal(t, s.ActionID, current.LastActionID)
}

func testParentRace(t *testing.T, pg *pkgtest.Postgres) {
	f, r := setup(t, pg)
	ctx := f.Context(t)
	f.Engine.Push = nil
	gateway := idgen.NewString()
	d := f.Definition()
	d.Spec = biz.Spec{Kind: biz.Offline, ProductID: f.Product, DeviceIDs: []string{gateway}, Parameters: biz.Parameters{RaiseAfter: new(time.Minute)}}
	parent := f.Publish(t, f.Create(t, biz.Policy, d))
	signal := f.Signal(parent, 1, biz.Raise)
	signal.Object.DeviceID = gateway
	clear(f.Managed)
	clear(f.Releases)
	child := f.Definition()
	child.Inhibition = &biz.Inhibition{ParentPolicyID: parent.ID, ParentDeviceID: gateway, ChildDeviceIDs: []string{f.Device}}
	p := f.Publish(t, f.Create(t, biz.Policy, child))
	group, root := errgroup.WithContext(ctx)
	start := make(chan int, 1)
	err := r.InTx(ctx, p.TenantID, func(tx context.Context) error {
		controls, err := r.Suppression(tx, p.ID, child, f.Clock.Now(), []string{f.Device})
		if err != nil {
			return err
		}
		require.False(t, controls.Parent)
		group.Go(func() error {
			return r.InTx(root, p.TenantID, func(tx context.Context) error {
				if err := transactionID(tx, r, start); err != nil {
					return err
				}
				_, err := f.Engine.Apply(tx, f.Command(signal.ActionID, "signal", "apply"), signal)
				return err
			})
		})
		blockedBy(tx, t, r, start)
		return nil
	})
	testutil.OK(t, err)
	testutil.OK(t, group.Wait())
	err = r.InTx(ctx, p.TenantID, func(tx context.Context) error {
		controls, err := r.Suppression(tx, p.ID, child, f.Clock.Now(), []string{f.Device})
		if err != nil {
			return err
		}
		require.True(t, controls.Parent)
		require.Equal(t, parent.ID, controls.ParentPolicyID)
		return nil
	})
	testutil.OK(t, err)
}
