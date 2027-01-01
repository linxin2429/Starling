package biz

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
)

type identity struct {
	account
	Key
}

type testBook struct {
	TimerRepo
	NearIndex
	clock                          clock.Clock
	mu                             sync.Mutex
	rows                           map[identity]*Timer
	supplement                     []*Timer
	inserts                        []Key
	near                           []NearEntry
	metrics                        map[Outcome]int
	indexErrors                    int
	countCalls, txCalls, conflicts int
	repeat, brokenIndex            bool
	fail                           string
}

func newBook() *testBook {
	return &testBook{rows: map[identity]*Timer{}, metrics: map[Outcome]int{}}
}

func (b *testBook) registrar(c clock.Clock, limit int64) *Registrar {
	b.clock = c
	return NewRegistrar(RegisterOptions{
		Tx: b, Repo: b, Index: b, Metrics: b, Clock: c, Logger: slog.New(slog.DiscardHandler),
		Quota: limit, Parallelism: 8, IDs: idgen.V7{},
	})
}

func (b *testBook) DecisionTime(context.Context, uuid.UUID) (time.Time, error) {
	return b.clock.Now().UTC().Truncate(time.Microsecond), nil
}

func (b *testBook) InTx(ctx context.Context, _ uuid.UUID, fn func(context.Context) error) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.txCalls++
	old := maps.Clone(b.rows)
	n := len(b.supplement)
	if b.repeat {
		b.repeat = false
		if err := fn(ctx); err != nil {
			return err
		}
		b.rows, b.supplement = maps.Clone(old), b.supplement[:n]
	}
	err := fn(ctx)
	if err == nil && b.fail == "commit" {
		err = errors.New("commit")
	}
	if err != nil {
		b.rows, b.supplement = old, b.supplement[:n]
	}
	return err
}

func (b *testBook) Lock(_ context.Context, tenant uuid.UUID, owner string, keys []Key) ([]*Timer, error) {
	if b.fail == "lock" {
		return nil, errors.New("lock")
	}
	var found []*Timer
	for _, key := range keys {
		if t := b.rows[identity{account{owner, tenant}, key}]; t != nil {
			found = append(found, t)
		}
	}
	return found, nil
}

func (b *testBook) Insert(_ context.Context, ts []*Timer) ([]Key, error) {
	if b.fail == "insert" {
		return nil, errors.New("insert")
	}
	if b.conflicts > 0 {
		b.conflicts--
		return nil, nil
	}
	var keys []Key
	for _, t := range ts {
		keys = append(keys, t.Key)
		b.inserts = append(b.inserts, t.Key)
		b.rows[identity{account{t.Owner, t.TenantID}, t.Key}] = t
	}
	return keys, nil
}

func (b *testBook) Update(_ context.Context, ts []*Timer) error {
	if b.fail == "update" {
		return errors.New("update")
	}
	for _, t := range ts {
		b.rows[identity{account{t.Owner, t.TenantID}, t.Key}] = t
	}
	return nil
}

func (b *testBook) EnqueueFired(_ context.Context, ts []*Timer) error {
	if b.fail == "enqueue" {
		return errors.New("enqueue")
	}
	b.supplement = append(b.supplement, ts...)
	return nil
}

func (b *testBook) CountPending(_ context.Context, tenant uuid.UUID, owner string, limit int64) (int64, error) {
	b.countCalls++
	if b.fail == "count" {
		return 0, errors.New("count")
	}
	var n int64
	for _, t := range b.rows {
		if t.Owner == owner && t.TenantID == tenant && t.State == Pending {
			n++
		}
	}
	return min(n, limit), nil
}

func (b *testBook) Add(_ context.Context, es []NearEntry) error {
	b.near = append(b.near, es...)
	if b.brokenIndex {
		return errors.New("cache")
	}
	return nil
}

func (b *testBook) IndexError(string) { b.indexErrors++ }

func (b *testBook) Operation(_ string, outcome Outcome, n int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.metrics[outcome] += n
}

func TestBatchOrderAndSupplement(t *testing.T) {
	b := newBook()
	c := clock.NewFake(time.Unix(1700000000, 233000))
	r := b.registrar(c, 3)
	ctx := t.Context()
	first := Spec{TenantID: idgen.New(), Key: Key{"test", "n"}, FireAt: c.Now().Add(111), Payload: []byte("b")}
	changed := first
	changed.Payload = []byte("new")
	newer := changed
	newer.Version = 2
	earlierKey := newer
	earlierKey.Key.Name = "a"
	b.brokenIndex = true
	got, err := r.Schedule(ctx, "one", []Spec{first, first, changed, newer, earlierKey, first})
	require.NoError(t, err)
	require.Equal(t, []Key{earlierKey.Key, first.Key}, b.inserts)
	require.Equal(t, map[Outcome]int{Created: 2, Replaced: 1, Superseded: 3}, b.metrics)
	require.Equal(t, Result{Outcome: Superseded}, got[1])
	require.Equal(t, Result{Outcome: Superseded}, got[2])
	require.NotEqual(t, got[0].FireID, got[3].FireID)
	require.Equal(t, Result{Outcome: Superseded, CurrentVersion: 2}, got[5])
	require.Len(t, b.supplement, 1)
	require.Equal(t, got[0].FireID, b.supplement[0].FireID)
	require.Equal(t, first.Payload, b.supplement[0].Payload)
	require.Len(t, b.near, 2)
	require.Equal(t, 1, b.indexErrors)
	require.Equal(t, 1, b.countCalls)
	k := identity{account{"one", first.TenantID}, first.Key}
	row := b.rows[k]
	require.True(t, row.FireAt.Equal(c.Now()))
	require.Equal(t, got[3].FireID, row.FireID)
	changed.Payload[0] = 'x'
	require.Equal(t, "new", string(row.Payload))

	ref := Ref{TenantID: first.TenantID, Key: first.Key}
	high := ref
	high.MaxVersion = new(int64(4))
	c.Advance(time.Second)
	got, err = r.Cancel(ctx, "one", []Ref{ref, high, ref})
	require.NoError(t, err)
	require.Equal(t, []Result{
		{Outcome: CancelSucceeded, CurrentVersion: 2},
		{Outcome: NotFound, CurrentVersion: 4},
		{Outcome: NotFound, CurrentVersion: 4},
	}, got)
	require.Nil(t, b.rows[k].Payload)
	require.Equal(t, row.ID, b.rows[k].ID)
	require.Equal(t, Canceled, b.rows[k].State)
	require.True(t, b.rows[k].EndedAt.Equal(c.Now()))
	require.Len(t, b.supplement, 2)
	require.Equal(t, row.FireID, b.supplement[1].FireID)
	require.Len(t, b.near, 2)
	require.Equal(t, 1, b.countCalls)
}

// 提交应答丢失后，整批重试、拆开重试或乱序重试都只能得到首次登记的 ID，不能覆盖内容或再生成 ID。
func TestSameVersionKeepsFirst(t *testing.T) {
	b := newBook()
	c := clock.NewFake(time.Unix(1700000000, 0))
	r := b.registrar(c, 3)
	ctx := t.Context()
	first := Spec{
		TenantID: idgen.New(), Key: Key{"test", "n"}, Version: 7, FireAt: c.Now().Add(time.Second), Payload: []byte("a"),
	}
	changed := first
	changed.FireAt, changed.Payload = c.Now().Add(time.Hour), []byte("b")
	k := identity{account{"one", first.TenantID}, first.Key}
	got, err := r.Schedule(ctx, "one", []Spec{first, changed, first})
	require.NoError(t, err)
	require.Equal(t, Created, got[0].Outcome)
	kept := Result{Outcome: Unchanged, CurrentVersion: 7, FireID: got[0].FireID}
	require.Equal(t, []Result{kept, kept}, got[1:])
	row := b.rows[k]
	for _, batch := range [][]Spec{{first, changed, first}, {changed}, {first}, {changed, first}} {
		got, err = r.Schedule(ctx, "one", batch)
		require.NoError(t, err)
		for _, res := range got {
			require.Equal(t, kept, res)
		}
	}
	c.Advance(time.Second)
	// 已到期但未标记。原消息可能已经处理完，调用方须改用其他键，不能当成还会触发。
	got, err = r.Schedule(ctx, "one", []Spec{first, changed})
	require.NoError(t, err)
	ended := Result{Outcome: Superseded, CurrentVersion: 7}
	require.Equal(t, []Result{ended, ended}, got)
	require.Same(t, row, b.rows[k])
	require.Equal(t, Pending, row.State)
	require.Equal(t, first.Payload, row.Payload)
	require.True(t, row.FireAt.Equal(first.FireAt))
	require.Empty(t, b.supplement)
	require.Len(t, b.near, 1)
	require.Equal(t, 1, b.countCalls)
}

func TestBatchBoundariesAndRetry(t *testing.T) {
	c := clock.NewFake(time.Unix(1700000000, 0))
	b := newBook()
	r := b.registrar(c, 1)
	spec := Spec{TenantID: idgen.New(), Key: Key{"test", "k"}, FireAt: c.Now().Add(MaxDelay)}
	late := spec
	late.FireAt = late.FireAt.Add(time.Nanosecond)
	_, err := r.Schedule(t.Context(), "one", []Spec{spec, late})
	require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	require.Contains(t, errorx.From(err).Metadata(), "field.timers[1].fire_time")
	_, err = r.Cancel(t.Context(), "one", []Ref{{}})
	require.Contains(t, errorx.From(err).Metadata(), "field.timers[0].tenant_id")
	require.Zero(t, b.txCalls)
	b.conflicts = 4
	_, err = r.Schedule(t.Context(), "one", []Spec{spec})
	require.ErrorIs(t, err, ErrConcurrentCreate)
	require.ErrorIs(t, err, ErrUnavailable)
	require.Equal(t, 4, b.txCalls)
	b.repeat = true
	got, err := r.Schedule(t.Context(), "one", []Spec{spec})
	require.NoError(t, err)
	require.Equal(t, Created, got[0].Outcome)
	require.Empty(t, b.near)
	require.Equal(t, 1, b.metrics[Created])
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = r.Schedule(ctx, "one", []Spec{spec})
	require.ErrorIs(t, err, context.Canceled)
}

func TestBatchQuotaIsolationAndRelease(t *testing.T) {
	c := clock.NewFake(time.Unix(1700000000, 0))
	b := newBook()
	r := b.registrar(c, 1)
	a := Spec{TenantID: idgen.New(), Key: Key{"k", "z"}, FireAt: c.Now().Add(time.Hour)}
	otherKey, otherTenant := a, a
	otherKey.Key.Name = "a"
	otherTenant.TenantID = idgen.New()
	got, err := r.Schedule(t.Context(), "one", []Spec{a, otherTenant, otherKey, a})
	require.NoError(t, err)
	require.Equal(t, Created, got[0].Outcome)
	require.Equal(t, Created, got[1].Outcome)
	require.Equal(t, QuotaExceeded, got[2].Outcome)
	require.Equal(t, Unchanged, got[3].Outcome)
	got, err = r.Schedule(t.Context(), "two", []Spec{a})
	require.NoError(t, err)
	require.Equal(t, Created, got[0].Outcome)
	require.Len(t, b.rows, 3)
	_, err = r.Cancel(t.Context(), "one", []Ref{{TenantID: a.TenantID, Key: a.Key, MaxVersion: new(int64(7))}})
	require.NoError(t, err)
	a.Version = 8
	got, err = r.Schedule(t.Context(), "one", []Spec{a})
	require.NoError(t, err)
	require.Equal(t, Result{Outcome: QuotaExceeded, CurrentVersion: 7}, got[0])
	c.Advance(time.Second)
	got, err = r.Schedule(t.Context(), "one", []Spec{a})
	require.NoError(t, err)
	require.Equal(t, Replaced, got[0].Outcome)
	require.Equal(t, 4, b.countCalls)
}

// partialTx 让首个租户提交后，其余租户的事务才因连接中断失败。
type partialTx struct {
	*testBook
	first     uuid.UUID
	committed chan struct{}
}

func (tx partialTx) InTx(ctx context.Context, tenant uuid.UUID, fn func(context.Context) error) error {
	if tenant == tx.first {
		defer close(tx.committed)
		return tx.testBook.InTx(ctx, tenant, fn)
	}
	<-tx.committed
	return errors.New("连接中断")
}

// 一个租户提交后整批报错，期间该身份又升版。原批迟到的重试不能覆盖新版本，也不能漏掉未提交的租户。
func TestPartialCommitRetry(t *testing.T) {
	b := newBook()
	c := clock.NewFake(time.Unix(1700000000, 0))
	r := b.registrar(c, 10)
	first := Spec{TenantID: idgen.New(), Key: Key{"k", "a"}, Version: 1, FireAt: c.Now().Add(time.Second), Payload: []byte("old")}
	second := first
	second.TenantID = idgen.New()
	items := []Spec{first, second}
	r.opts.Tx = partialTx{b, first.TenantID, make(chan struct{})}
	_, err := r.Schedule(t.Context(), "one", items)
	require.ErrorIs(t, err, ErrUnavailable)
	require.Len(t, b.rows, 1)
	r.opts.Tx = b

	k := identity{account{"one", first.TenantID}, first.Key}
	committed := b.rows[k].FireID
	got, err := r.Schedule(t.Context(), "one", []Spec{first})
	require.NoError(t, err)
	require.Equal(t, []Result{{Outcome: Unchanged, CurrentVersion: 1, FireID: committed}}, got)
	newer := first
	newer.Version, newer.Payload = 2, []byte("new")
	_, err = r.Schedule(t.Context(), "one", []Spec{newer})
	require.NoError(t, err)
	got, err = r.Schedule(t.Context(), "one", items)
	require.NoError(t, err)
	require.Equal(t, Result{Outcome: Superseded, CurrentVersion: 2}, got[0])
	require.Equal(t, Created, got[1].Outcome)
	require.Equal(t, newer.Payload, b.rows[k].Payload)
	require.Len(t, b.rows, 2)
	require.Empty(t, b.supplement)
}

// slowLock 模拟登记事务排队等锁，锁齐时已过去 wait。
type slowLock struct {
	*testBook
	clk  *clock.Fake
	wait time.Duration
}

func (b slowLock) Lock(ctx context.Context, tenant uuid.UUID, owner string, keys []Key) ([]*Timer, error) {
	b.clk.Advance(b.wait)
	return b.testBook.Lock(ctx, tenant, owner, keys)
}

// 是否到期以锁齐后的时刻为准。等锁期间到期的定时器被升版或取消时，原消息仍须补投。
func TestDecisionAfterLock(t *testing.T) {
	for _, wait := range []time.Duration{time.Second - time.Microsecond, time.Second} {
		c := clock.NewFake(time.Unix(1700000000, 0))
		b := newBook()
		r := b.registrar(c, 10)
		a := Spec{TenantID: idgen.New(), Key: Key{"k", "a"}, FireAt: c.Now().Add(time.Second)}
		first, err := r.Schedule(t.Context(), "one", []Spec{a})
		require.NoError(t, err)
		r.opts.Repo = slowLock{b, c, wait}
		a.Version, a.FireAt = 1, a.FireAt.Add(wait)
		second, err := r.Schedule(t.Context(), "one", []Spec{a})
		require.NoError(t, err)
		_, err = r.Cancel(t.Context(), "one", []Ref{{TenantID: a.TenantID, Key: a.Key}})
		require.NoError(t, err)
		if wait < time.Second {
			require.Empty(t, b.supplement)
			continue
		}
		require.Len(t, b.supplement, 2)
		require.Equal(t, first[0].FireID, b.supplement[0].FireID)
		require.Equal(t, second[0].FireID, b.supplement[1].FireID)
	}
}

func TestRegistrationRollback(t *testing.T) {
	for _, phase := range []string{"lock", "count", "insert", "update", "enqueue", "commit"} {
		t.Run(phase, func(t *testing.T) {
			c := clock.NewFake(time.Unix(1700000000, 0))
			b := newBook()
			r := b.registrar(c, 2)
			a := Spec{TenantID: idgen.New(), Key: Key{"k", "a"}, FireAt: c.Now()}
			_, err := r.Schedule(t.Context(), "one", []Spec{a})
			require.NoError(t, err)
			a.Version++
			second := a
			second.Key.Name = "b"
			b.fail = phase
			c.Advance(10 * time.Second)
			_, err = r.Schedule(t.Context(), "one", []Spec{a, second})
			require.ErrorIs(t, err, ErrUnavailable)
			require.Len(t, b.rows, 1)
			require.Empty(t, b.supplement)
			b.fail = ""
			got, err := r.Schedule(t.Context(), "one", []Spec{a, second})
			require.NoError(t, err)
			require.Equal(t, Created, got[1].Outcome)
			require.Len(t, b.supplement, 1)
		})
	}
}
