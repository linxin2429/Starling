//go:build integration

package data

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// together 使 calls 按顺序进入同一个合并事务，返回各自的错误。
func (f *setup) together(t *testing.T, tenant uuid.UUID, calls ...func() error) []error {
	t.Helper()
	holder := &write{}
	require.True(t, f.r.groups.join(tenant, holder), "租户没有正在执行的事务")
	results := make([]chan error, len(calls))
	for i, call := range calls {
		results[i] = make(chan error, 1)
		go func() { results[i] <- call() }()
		require.Eventually(t, func() bool { return f.r.groups.length(tenant) == i+1 }, 5*time.Second, time.Millisecond)
	}
	f.r.groups.finish(tenant, []*write{holder})
	errs := make([]error, len(calls))
	for i := range results {
		select {
		case errs[i] = <-results[i]:
		case <-time.After(20 * time.Second):
			t.Fatalf("第 %d 个写入没有返回", i)
		}
	}
	require.Zero(t, f.r.groups.length(tenant))
	return errs
}

// 同一指令的写出、送达与应答，以及同租户的其他写入在一个事务中提交，各自得到自己的结果。
func (f *setup) grouping(t *testing.T) {
	ctx, first, req := seed(t, f.now)
	r := f.r
	another := func(at time.Time) biz.Command {
		c := first
		c.ID, c.DeviceID = idgen.NewV7At(at), idgen.New()
		return c
	}
	second, third := another(f.now), another(f.now)
	assertOK(t, r.Create(ctx, first, req))
	assertOK(t, r.Create(ctx, second, biz.Request{Method: req.Method, ID: idgen.New()}))
	got := make([]biz.Command, 5)
	change := func(i int, ref biz.Ref, fn func(*biz.Change) error) func() error {
		return func() (err error) { got[i], err = r.Change(ctx, ref, fn); return err }
	}
	foreign := second.Ref
	foreign.DeviceID = idgen.New()
	before := f.commits(t)
	errs := f.together(
		t, first.TenantID,
		change(0, first.Ref, func(m *biz.Change) error { m.Written(f.now, false); return nil }),
		change(1, first.Ref, func(m *biz.Change) error { m.Receipt(f.now, f.now); return nil }),
		func() error { return r.Create(ctx, third, biz.Request{Method: req.Method, ID: idgen.New()}) },
		change(2, second.Ref, func(m *biz.Change) error { m.Written(f.now, false); return &biz.Deferred{Delay: time.Second} }),
		change(4, foreign, func(*biz.Change) error { t.Error("不应读到其他设备的指令"); return nil }),
		change(3, first.Ref, func(m *biz.Change) error {
			m.Answer(biz.Reply{Code: 200, At: f.now, Output: []byte(`{"ok":true}`)}, f.now)
			return nil
		}),
	)
	require.Equal(t, int64(1), f.commits(t)-before, "一个事务")
	for _, i := range []int{0, 1, 2, 5} {
		assertOK(t, errs[i])
	}
	var deferred *biz.Deferred
	require.ErrorAs(t, errs[3], &deferred)
	require.ErrorIs(t, errs[4], biz.ErrCommandNotFound)
	require.Equal(t, []biz.State{biz.Sent, biz.Delivered, biz.Succeeded}, []biz.State{got[0].State, got[1].State, got[3].State})
	require.Equal(t, []int64{2, 3, 4}, []int64{got[0].Revision, got[1].Revision, got[3].Revision})
	saved, err := r.Get(ctx, first.Ref)
	assertOK(t, err)
	require.Equal(t, biz.Succeeded, saved.State)
	require.Equal(t, int64(4), saved.Revision)
	require.False(t, saved.SentAt.IsZero() || saved.DeliveredAt.IsZero() || saved.RepliedAt.IsZero())
	require.JSONEq(t, `{"ok":true}`, saved.OutputJSON)
	saved, err = r.Get(ctx, second.Ref)
	assertOK(t, err)
	require.Equal(t, biz.Created, saved.State, "返回错误的变更不写入")
	require.Equal(t, []int64{4, 1, 1}, []int64{f.events(t, first), f.events(t, second), f.events(t, third)}, "每个版本一条事件")
}

// 一个写入违反约束使合并事务回滚时，只有它失败。
func (f *setup) groupConflict(t *testing.T) {
	ctx, c, req := seed(t, f.now)
	r := f.r
	assertOK(t, r.Create(ctx, c, req))
	fresh, repeated := c, c
	fresh.ID, repeated.ID = idgen.NewV7At(f.now), idgen.NewV7At(f.now)
	calls := 0
	errs := f.together(
		t, c.TenantID,
		func() error { return r.Create(ctx, fresh, biz.Request{Method: req.Method, ID: idgen.New()}) },
		func() error { return r.Create(ctx, repeated, req) },
		func() error {
			_, err := r.Change(ctx, c.Ref, func(m *biz.Change) error { calls++; m.Written(f.now, false); return nil })
			return err
		},
	)
	assertOK(t, errs[0])
	require.ErrorIs(t, errs[1], biz.ErrDuplicate)
	assertOK(t, errs[2])
	require.Equal(t, 2, calls, "回滚后以锁定的内容重新计算")
	_, err := r.Get(ctx, repeated.Ref)
	require.ErrorIs(t, err, biz.ErrCommandNotFound)
	saved, err := r.Get(ctx, c.Ref)
	assertOK(t, err)
	require.Equal(t, biz.Sent, saved.State)
	require.Equal(t, []int64{2, 1, 0}, []int64{f.events(t, c), f.events(t, fresh), f.events(t, repeated)})
}

// commits 返回写入过事件的事务数。
func (f *setup) commits(t *testing.T) int64 {
	t.Helper()
	var n int64
	require.NoError(t, f.db.Migrator.Gorm().WithContext(t.Context()).
		Raw("SELECT count(DISTINCT xmin::text) FROM mq_outbox").Row().Scan(&n))
	return n
}

// events 返回一条指令写入的状态变化事件数。
func (f *setup) events(t *testing.T, c biz.Command) int64 {
	t.Helper()
	var n int64
	require.NoError(t, f.r.tenant(t.Context(), c.TenantID, func(_ context.Context, tx *gorm.DB) error {
		return tx.Raw(`SELECT count(*) FROM mq_outbox WHERE ce_type LIKE '%state_changed%'
			AND position(convert_to(?, 'UTF8') IN payload) > 0`, c.ID.String()).Row().Scan(&n)
	}))
	return n
}
