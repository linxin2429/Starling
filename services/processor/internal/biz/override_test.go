package biz

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/principal"
)

type overrideFixture struct {
	uc                                                 *Overrides
	target                                             Override
	current                                            Override
	list, removed                                      []Override
	total                                              int
	version                                            int64
	lookupErr, listErr, pruneErr, writeErr, productErr error
	verify                                             func(context.Context, OverrideKey) (int64, error)
	auditErrAt, writes, failures, opened, syncFailures int
	cancel                                             func()
	audits                                             []OverrideAudit
	order                                              []string
	applied                                            []OverrideAction
	logs                                               bytes.Buffer
}

func newOverrideFixture(t *testing.T) *overrideFixture {
	t.Helper()
	f := &overrideFixture{version: 7}
	f.target = Override{TenantID: idgen.New(), ProductID: idgen.New(), UserID: idgen.New(), ScriptVersion: 7, Action: OverrideOpen}
	logger, _, err := log.New(log.Config{}, &f.logs)
	require.NoError(t, err)
	f.uc = NewOverrides(f, f, f, f, logger, clock.Real())
	return f
}

func (f *overrideFixture) admin(ctx context.Context) context.Context {
	ctx = log.WithFields(ctx, slog.String(log.KeyRequestID, "req-1"))
	return principal.WithPrincipal(ctx, &principal.Principal{
		Type: principal.TypeUser, ID: f.target.UserID.String(), TenantID: f.target.TenantID.String(), PlatformAdmin: true,
	})
}

func (f *overrideFixture) ScriptVersion(ctx context.Context, key OverrideKey) (int64, error) {
	if key != f.target.OverrideKey {
		return f.verify(ctx, key)
	}
	return f.version, f.productErr
}

func (f *overrideFixture) Lookup(_ context.Context, key OverrideKey) (Override, int, error) {
	if key != f.target.OverrideKey {
		return Override{}, 0, errors.New("未按认证租户查询")
	}
	return f.current, f.total, f.lookupErr
}

func (f *overrideFixture) List(context.Context) ([]Override, error) {
	return slices.Clone(f.list), f.listErr
}

func (f *overrideFixture) Prune(_ context.Context, stale []Override) (int, error) {
	f.removed = stale
	return f.total - len(stale), f.pruneErr
}

func (f *overrideFixture) Write(ctx context.Context, row Override) (Override, error) {
	f.writes++
	f.order = append(f.order, "write")
	if err := ctx.Err(); err != nil {
		return Override{}, err
	}
	if f.writeErr != nil {
		return Override{}, f.writeErr
	}
	row.Sequence = f.current.Sequence + 1
	row.UpdateTime = f.uc.clock.Now()
	f.current = row
	return row, nil
}

func (f *overrideFixture) Record(ctx context.Context, entry OverrideAudit) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.audits = append(f.audits, entry)
	f.order = append(f.order, entry.Action)
	if f.cancel != nil {
		f.cancel()
	}
	if len(f.audits) == f.auditErrAt {
		return errors.New("审计发布未确认")
	}
	return nil
}

func (f *overrideFixture) SetOverrides(n int)   { f.opened = n }
func (f *overrideFixture) OverrideSyncFailure() { f.syncFailures++ }
func (f *overrideFixture) AuditResultFailure()  { f.failures++ }
func (f *overrideFixture) OpenCircuit(uuid.UUID, uuid.UUID, int64) {
	f.applied = append(f.applied, OverrideOpen)
}

func (f *overrideFixture) ResetCircuit(uuid.UUID, uuid.UUID, int64) {
	f.applied = append(f.applied, OverrideReset)
}

func TestOverrideAuthorization(t *testing.T) {
	t.Parallel()
	f := newOverrideFixture(t)
	ctx := f.admin(t.Context())
	admin, _ := principal.From(ctx)
	for _, tt := range []struct {
		name    string
		corrupt func(*principal.Principal)
	}{
		{"普通用户", func(p *principal.Principal) { p.PlatformAdmin = false }},
		{"应用", func(p *principal.Principal) { p.Type = principal.TypeApp }},
		{"服务", func(p *principal.Principal) { p.Type = principal.TypeService }},
		{"无租户", func(p *principal.Principal) { p.TenantID = "" }},
		{"无操作者", func(p *principal.Principal) { p.ID = uuid.Nil.String() }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			caller := *admin
			tt.corrupt(&caller)
			ctx := principal.WithPrincipal(t.Context(), &caller)
			_, err := f.uc.Get(ctx, f.target.ProductID)
			assert.True(t, errorx.IsReason(err, errorx.ReasonPermissionDenied))
			for _, action := range []OverrideAction{OverrideOpen, OverrideReset} {
				_, err = f.uc.Change(ctx, f.target.ProductID, 7, action)
				assert.True(t, errorx.IsReason(err, errorx.ReasonPermissionDenied))
			}
		})
	}
	_, err := f.uc.Get(t.Context(), f.target.ProductID)
	assert.True(t, errorx.IsReason(err, errorx.ReasonPermissionDenied))
	_, err = f.uc.Change(ctx, uuid.Nil, 7, OverrideOpen)
	assert.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument))
	_, err = f.uc.Change(ctx, f.target.ProductID, 7, "wrong")
	assert.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument))
	_, err = f.uc.Change(ctx, f.target.ProductID, 0, OverrideOpen)
	assert.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument))
	assert.Empty(t, f.order)
}

func TestOverrideReadAndWrite(t *testing.T) {
	t.Parallel()
	f := newOverrideFixture(t)
	ctx := f.admin(t.Context())
	pid := f.target.ProductID
	current, err := f.uc.Get(ctx, pid)
	require.NoError(t, err)
	assert.Equal(t, Override{OverrideKey: f.target.OverrideKey}, current)
	opened, err := f.uc.Change(ctx, pid, 7, OverrideOpen)
	require.NoError(t, err)
	assert.Equal(t, f.target.UserID, opened.UserID)
	same, err := f.uc.Change(ctx, pid, 7, OverrideOpen)
	require.NoError(t, err)
	assert.Equal(t, opened, same)
	assert.Equal(t, []string{"open_requested", "write", "opened"}, f.order)
	require.Len(t, f.audits, 2)
	assert.Nil(t, f.audits[0].Before)
	assert.Equal(t, opened, *f.audits[1].After)
	f.version = 8
	current, err = f.uc.Get(ctx, pid)
	require.NoError(t, err)
	assert.Equal(t, opened, current, "版本更新不隐藏最后一次干预")
	_, err = f.uc.Change(ctx, pid, 7, OverrideReset)
	require.ErrorIs(t, err, ErrOverrideVersionMismatch)
	assert.Equal(t, map[string]string{"product": pid.String(), "script_version": "7", "current_version": "8"},
		errorx.From(err).Metadata())
	for range 2 {
		_, err = f.uc.Change(ctx, pid, 8, OverrideReset)
		require.NoError(t, err)
	}
	require.Len(t, f.audits, 6)
	assert.Equal(t, opened, *f.audits[2].Before)
	assert.Equal(t, "reset_requested", f.audits[4].Action)
	assert.Equal(t, "reset", f.audits[5].Action)
	assert.Equal(t, int64(3), f.current.Sequence, "重复重置要再次清除自动计数")
	f.uc.clock = clock.NewFake(f.current.UpdateTime.Add(ResetRetention))
	current, err = f.uc.Get(ctx, pid)
	require.NoError(t, err)
	assert.Equal(t, Override{OverrideKey: f.target.OverrideKey}, current)
}

func TestOverrideFailures(t *testing.T) {
	t.Parallel()
	dep := errors.New("依赖故障")
	for _, tt := range []struct {
		name   string
		setup  func(*overrideFixture)
		want   error
		audits int
	}{
		{"产品不存在", func(f *overrideFixture) { f.productErr = ErrOverrideProductNotFound }, ErrOverrideProductNotFound, 0},
		{"脚本未发布", func(f *overrideFixture) { f.version = 0 }, ErrOverrideVersionMismatch, 0},
		{"产品故障", func(f *overrideFixture) { f.productErr = dep }, ErrOverrideUnavailable, 0},
		{"读取失败", func(f *overrideFixture) { f.lookupErr = dep }, ErrOverrideUnavailable, 0},
		{"请求审计失败", func(f *overrideFixture) { f.auditErrAt = 1 }, ErrOverrideUnavailable, 1},
		{"写入未发出", func(f *overrideFixture) { f.writeErr = dep }, ErrOverrideUnavailable, 2},
		{"并发达到上限", func(f *overrideFixture) { f.writeErr = ErrOverrideQuota }, ErrOverrideQuota, 2},
		{"写入结果未知", func(f *overrideFixture) { f.writeErr = ErrOverrideUnknown }, ErrOverrideUnknown, 2},
		{"结果审计失败", func(f *overrideFixture) { f.auditErrAt = 2 }, nil, 2},
		{"写入和审计均失败", func(f *overrideFixture) { f.writeErr = ErrOverrideUnknown; f.auditErrAt = 2 }, ErrOverrideUnknown, 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := newOverrideFixture(t)
			tt.setup(f)
			ctx, cancel := context.WithCancel(f.admin(t.Context()))
			defer cancel()
			f.cancel = cancel // 第一条审计发布时客户端断开，写入及结果审计仍要完成。
			_, err := f.uc.Change(ctx, f.target.ProductID, 7, OverrideOpen)
			require.ErrorIs(t, err, tt.want)
			require.Len(t, f.audits, tt.audits)
			if tt.audits < 2 {
				assert.Zero(t, f.writes)
				return
			}
			assert.Equal(t, 1, f.writes)
			assert.Equal(t, errorx.ReasonOf(tt.want), f.audits[1].ErrorReason)
			assert.Equal(t, tt.want == nil, f.audits[1].After != nil)
			if f.auditErrAt == 2 {
				assert.Equal(t, 1, f.failures)
				assert.Contains(t, f.logs.String(), "req-1")
				assert.Contains(t, f.logs.String(), f.target.Name())
			}
		})
	}
}

func TestOverrideTooLate(t *testing.T) {
	t.Parallel()
	f := newOverrideFixture(t)
	ctx, cancel := context.WithTimeout(f.admin(t.Context()), time.Second)
	defer cancel()
	_, err := f.uc.Change(ctx, f.target.ProductID, 7, OverrideOpen)
	require.ErrorIs(t, err, ErrOverrideUnavailable)
	assert.Empty(t, f.order)
}

func fullOverrideTable(t *testing.T) *overrideFixture {
	t.Helper()
	f := newOverrideFixture(t)
	f.total = MaxOverrides
	for i := range MaxOverrides {
		row := f.target
		row.ProductID = idgen.New()
		row.Sequence = int64(i + 1)
		row.UpdateTime = time.Unix(row.Sequence, 0)
		f.list = append(f.list, row)
	}
	slices.Reverse(f.list)
	return f
}

func TestOverrideCleanOldest(t *testing.T) {
	t.Parallel()
	f := fullOverrideTable(t)
	f.list[999].Action = OverrideReset
	var calls atomic.Int32
	f.verify = func(_ context.Context, key OverrideKey) (int64, error) {
		calls.Add(1)
		switch key.ProductID {
		case f.list[998].ProductID:
			return 0, ErrOverrideProductNotFound
		case f.list[949].ProductID:
			return 8, nil
		case f.list[948].ProductID:
			t.Error("超过 50 条被核实")
		case f.list[980].ProductID:
			return 0, ErrOverrideUnavailable
		}
		return 7, nil
	}
	_, err := f.uc.Change(f.admin(t.Context()), f.target.ProductID, 7, OverrideOpen)
	require.NoError(t, err)
	assert.Equal(t, int32(50), calls.Load())
	assert.ElementsMatch(t, []Override{f.list[998], f.list[949]}, f.removed)
	assert.Equal(t, 1, f.writes)
}

func TestOverrideCleanupBudget(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := fullOverrideTable(t)
		var calls atomic.Int32
		f.verify = func(ctx context.Context, _ OverrideKey) (int64, error) {
			calls.Add(1)
			<-ctx.Done()
			return 0, ctx.Err()
		}
		start := time.Now()
		_, err := f.uc.Change(f.admin(t.Context()), f.target.ProductID, 7, OverrideOpen)
		require.ErrorIs(t, err, ErrOverrideQuota)
		assert.Equal(t, "script_circuit_overrides", errorx.From(err).Metadata()["quota"])
		assert.Equal(t, int32(10), calls.Load())
		assert.Equal(t, 500*time.Millisecond, time.Since(start))
		assert.Empty(t, f.order, "预检时配额已满不产生审计")
		f.listErr = errors.New("读取失败")
		require.ErrorIs(t, f.uc.makeRoom(t.Context()), ErrOverrideUnavailable)
		f.listErr = nil
		f.list = f.list[:1]
		require.NoError(t, f.uc.makeRoom(t.Context()))
		f.list = make([]Override, MaxOverrides)
		f.pruneErr = errors.New("清理失败")
		require.ErrorIs(t, f.uc.makeRoom(t.Context()), ErrOverrideUnavailable)
	})
}

func TestOverrideSync(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := newOverrideFixture(t)
		clk := clock.NewFake(time.Unix(2_000_000, 0))
		watch := NewOverrideSync(f, f, f, f.uc.logger, clk, 5*time.Second)
		assert.NotEmpty(t, watch.Name())
		open, reset, old := f.target, f.target, f.target
		open.Sequence = 2
		reset.Sequence, reset.Action, reset.UpdateTime = 1, OverrideReset, clk.Now()
		old.Sequence, old.Action, old.UpdateTime = 3, OverrideReset, clk.Now().Add(-ResetRetention)
		f.list = []Override{open, old, reset}
		watch.Load(t.Context())
		want := []OverrideAction{OverrideReset, OverrideOpen}
		assert.Equal(t, want, f.applied)
		assert.Equal(t, 1, f.opened)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- watch.Run(ctx) }()
		synctest.Wait()
		tick := func() { clk.Advance(5 * time.Second); synctest.Wait() }
		tick()
		assert.Equal(t, want, f.applied, "不能重复重置自动计数")
		f.listErr = errors.New("暂时不可用")
		tick()
		assert.Equal(t, 1, f.syncFailures)
		assert.Equal(t, 1, f.opened)
		f.listErr = nil
		f.list = nil
		tick()
		assert.Equal(t, want, f.applied, "缺少记录不能视为重置")
		assert.Zero(t, f.opened)
		reset.Sequence = 4
		f.list = []Override{reset}
		tick()
		assert.Equal(t, []OverrideAction{OverrideReset, OverrideOpen, OverrideReset}, f.applied)
		cancel()
		require.NoError(t, <-done)
	})
}

func TestOverrideSkipCanceledCleanup(t *testing.T) {
	t.Parallel()
	f := newOverrideFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	assert.Empty(t, f.uc.staleOverrides(ctx, []Override{f.target}))
}
