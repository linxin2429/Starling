//go:build integration

package data

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// 只在正式 Guard 取得共享锁后停住执行，第二个事务用 NOWAIT 验证排他锁仍被阻挡。
type matrixHeld struct {
	wf.Catalog
	acquired func()
}

func (h matrixHeld) Lock(ctx context.Context, tenant string, selected []wf.Binding) error {
	if err := h.Catalog.Lock(ctx, tenant, selected); err != nil {
		return err
	}
	h.acquired()
	return nil
}

func (m *matrixCatalog) holdThroughCut(t *testing.T, commit func()) {
	t.Helper()
	var calls int
	m.runtime.Catalog = matrixHeld{Catalog: m.cat, acquired: func() {
		calls++
		m.advance(t, m.cut)
		err := m.reader.InTx(t.Context(), m.Tenant, func(ctx context.Context) error {
			var active int64
			return m.reader.DB.Conn(ctx).Raw(`SELECT active_revision FROM rule_signal_head
 WHERE tenant_id=? AND policy_id=? FOR UPDATE NOWAIT`, m.Tenant, m.Policy).Scan(&active).Error
		})
		require.Equal(t, db.SQLStateLockNotAvailable, db.SQLState(err))
	}}
	defer func() { m.runtime.Catalog = m.cat }()
	commit()
	require.Equal(t, 1, calls)
}

func (m *matrixCatalog) seal(t *testing.T, order matrixOrder) []byte {
	t.Helper()
	ctx := t.Context()
	switch order {
	case unassigned:
		m.drainBudget(t)
		m.raise(t, m.q)
	case signalFirst:
		m.sample(t, m.A, 9, m.due, m.q.Version.ID)
		require.NoError(t, m.runtime.ObserveTimer(ctx, m.aTimer))
	case sealFirst, observationFirst:
	}
	prior := m.cut.Add(-time.Millisecond)
	probe := func() { m.sample(t, m.C, 9, prior, m.q.Version.ID) }
	if order == observationFirst {
		m.holdThroughCut(t, probe)
	} else {
		probe()
	}
	var original []byte
	if order == signalFirst {
		m.holdThroughCut(t, func() { m.tick(t, wf.Settle, 1) })
		original = m.signal(t, m.q)
	}
	old := m.binding(t, m.A, prior)
	m.advance(t, m.cut)
	var waiting wf.Action
	if order == unassigned {
		waiting = m.claim(t, 1)
	}
	require.NoError(t, m.cat.Refresh(ctx, m.Tenant))
	head, err := m.reader.Head(ctx, m.Tenant, m.Policy, 2)
	require.NoError(t, err)
	require.True(t, head.Sealed)
	require.Equal(t, int64(2), head.ActiveRevision)
	again := m.binding(t, m.A, prior)
	for _, b := range []*wf.Binding{&old, &again} {
		require.ErrorIs(t, m.reader.InTx(ctx, m.Tenant, func(ctx context.Context) error {
			return m.cat.Lock(ctx, m.Tenant, []wf.Binding{*b})
		}), catalog.ErrConflict)
	}
	if m.due.Before(m.cut) {
		m.fence(t, order == signalFirst)
	}
	if order == unassigned {
		m.transfer(t, waiting, prior)
	}
	return original
}

func (m *matrixCatalog) fence(t *testing.T, numbered bool) {
	t.Helper()
	q := catalog.Query{Actor: catalog.Actor{TenantID: m.Tenant, All: true}, RuleID: m.Policy, Limit: 10}
	rows, from, err := m.cat.Fences(t.Context(), q, 2)
	require.NoError(t, err)
	require.Equal(t, int64(1), from)
	for i := range rows {
		f := &rows[i]
		if f.ObjectID != m.A {
			continue
		}
		require.True(t, f.Compatible)
		require.Equal(t, m.a.StateEpoch, f.Epoch)
		if numbered {
			require.Equal(t, int64(1), f.Sequence)
		} else {
			require.Zero(t, f.Sequence)
		}
		return
	}
	t.Fatal("封口清单缺失 A")
}

// 在 A 结算前耗尽令牌。实际等待、领取、失租、复核和编号均走正式事务。
func (m *matrixCatalog) drainBudget(t *testing.T) {
	t.Helper()
	m.advance(t, m.due)
	require.NoError(t, m.reader.InTx(t.Context(), m.Tenant, func(ctx context.Context) error {
		return changed(m.reader.DB.Conn(ctx).Exec(`INSERT INTO rule_guard
 (id,tenant_id,kind,owner_id,object_id,tokens,accounted_at,created_at,updated_at)
 VALUES (?,?,'RATE',?,?,0,?,?,?)`, idgen.New(), m.Tenant, m.a.RuleID, m.a.RuleID, m.due, m.due, m.due))
	}))
}

func (m *matrixCatalog) claim(t *testing.T, revision int64) wf.Action {
	t.Helper()
	batch, err := m.storage.Claim(t.Context(), m.Tenant, "ACTION", 4)
	require.NoError(t, err)
	require.Len(t, batch, 1)
	a := batch[0]
	require.Equal(t, wf.Waiting, a.View.Status)
	require.Equal(t, revision, a.ReviewRevision)
	require.Equal(t, "RAISE", a.Intent.Signal)
	require.Empty(t, a.Wire)
	return a
}

func (m *matrixCatalog) transfer(t *testing.T, old wf.Action, prior time.Time) {
	t.Helper()
	ctx := t.Context()
	_, err := m.storage.NumberSignal(ctx, old, m.binding(t, m.A, prior), m.cat)
	require.ErrorIs(t, err, catalog.ErrConflict)
	current := m.claim(t, 2)
	require.Equal(t, old.View.ID, current.View.ID)
	require.Greater(t, current.Lease, old.Lease)
	next := m.binding(t, m.A, m.cut)
	issued, err := m.storage.NumberSignal(ctx, current, next, m.cat)
	require.NoError(t, err)
	require.Equal(t, old.View.ID, issued.View.ID)
	require.Equal(t, issued.Wire, m.signal(t, m.r))
	_, err = m.storage.NumberSignal(ctx, current, next, m.cat)
	require.Error(t, err)
}
