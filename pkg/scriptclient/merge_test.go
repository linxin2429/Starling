package scriptclient

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
)

// gate 逐次放行服务端调用，使测试能在名额占满时排好队列。
type gate struct {
	entered chan []*scriptv1.ScriptInput
	release chan error
}

func newGate() (*gate, *server) {
	g := &gate{entered: make(chan []*scriptv1.ScriptInput, 64), release: make(chan error, 64)}
	return g, &server{run: func(ctx context.Context, _ *scriptv1.ScriptRef, in []*scriptv1.ScriptInput) ([]*scriptv1.ScriptOutput, error) {
		g.entered <- in
		select {
		case err := <-g.release:
			return echo(in), err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
}

type reply struct {
	out []Output
	err error
}

type caller struct {
	t *testing.T
	c *Client
}

func (k caller) start(ctx context.Context, op method, ref ScriptRef, in []Input) <-chan reply {
	done := make(chan reply, 1)
	go func() {
		out, err := k.c.run(ctx, ref, in, op)
		done <- reply{out, err}
	}()
	return done
}

// queue 发起调用并等到它进入租户队列。
func (k caller) queue(ctx context.Context, op method, ref ScriptRef, in []Input) <-chan reply {
	k.t.Helper()
	before := k.waiting(ref)
	done := k.start(ctx, op, ref, in)
	require.Eventually(k.t, func() bool { return k.waiting(ref) == before+1 }, 10*time.Second, time.Millisecond)
	return done
}

func (k caller) waiting(ref ScriptRef) int {
	k.c.quota.mu.Lock()
	defer k.c.quota.mu.Unlock()
	if l := k.c.quota.users[ref.TenantID]; l != nil {
		return len(l.waiting)
	}
	return 0
}

func labeled(name string, n int) []Input {
	in := input(n)
	for i := range in {
		in[i].Data = fmt.Appendf(nil, "%s-%d", name, i)
	}
	return in
}

func requireEcho(t *testing.T, name string, n int, r reply) {
	t.Helper()
	require.NoError(t, r.err)
	require.Len(t, r.out, n)
	for i, o := range r.out {
		assert.Equal(t, fmt.Sprint(i), o.ID)
		assert.Equal(t, fmt.Sprintf("%s-%d", name, i), string(o.Data))
		assert.EqualValues(t, 200, o.DeviceCode)
	}
}

func singleSlot(t *testing.T) (caller, *gate, *observedClock) {
	t.Helper()
	cfg := config()
	cfg.MaxInFlightPerTenant = 1
	g, svc := newGate()
	clk := manualClock()
	return caller{t, fakeClient(t, cfg, map[string]*server{"p0": svc}, WithClock(clk))}, g, clk
}

func TestWaitingCallsMerge(t *testing.T) {
	t.Parallel()
	k, g, _ := singleSlot(t)
	ctx, ref := t.Context(), script()
	next := ref
	next.Version++
	first := k.start(ctx, decode, ref, labeled("first", 2))
	require.Len(t, read(t, g.entered), 2)
	a := k.queue(ctx, decode, ref, labeled("a", 5))
	b := k.queue(ctx, encode, ref, labeled("b", 1))
	c := k.queue(ctx, decode, ref, labeled("c", 6))
	d := k.queue(ctx, decode, next, labeled("d", 1))
	e := k.queue(ctx, decode, ref, labeled("e", 6))
	f := k.queue(ctx, decode, ref, labeled("f", 5))

	g.release <- nil
	requireEcho(t, "first", 2, read(t, first))
	// a、c、f 恰好 16 条。e 放不下，留到下一次；函数或版本不同的不合并。
	in := read(t, g.entered)
	require.Len(t, in, 16)
	ids := make(map[string]bool)
	for _, item := range in {
		ids[item.GetId()] = true
	}
	require.Len(t, ids, 16, "合并后的关联标识不能重复")
	g.release <- nil
	requireEcho(t, "a", 5, read(t, a))
	requireEcho(t, "c", 6, read(t, c))
	requireEcho(t, "f", 5, read(t, f))
	for _, step := range []struct {
		name string
		n    int
		done <-chan reply
	}{{"b", 1, b}, {"d", 1, d}, {"e", 6, e}} {
		require.Len(t, read(t, g.entered), step.n)
		g.release <- nil
		requireEcho(t, step.name, step.n, read(t, step.done))
	}
	assert.Empty(t, k.c.quota.users)
	assert.Empty(t, k.c.scripts.keys)
}

func TestMergeRespectsBytes(t *testing.T) {
	t.Parallel()
	q := quota{limit: 1, users: make(map[uuid.UUID]*lane)}
	ref := script()
	large := func(n int) []Input {
		in := input(n)
		for i := range in {
			in[i].Data = make([]byte, 256<<10)
		}
		return in
	}
	require.True(t, q.join(newTicket(ref, decode, input(1))))
	head, big, small := newTicket(ref, decode, large(8)), newTicket(ref, decode, large(7)), newTicket(ref, decode, large(6))
	for _, w := range []*ticket{head, big, small} {
		require.False(t, q.join(w))
	}
	q.leave(ref.TenantID)
	require.Equal(t, []*ticket{small}, <-head.grant)
	require.Equal(t, []*ticket{big}, q.users[ref.TenantID].waiting)
}

func TestMergedFailureReachesEveryCaller(t *testing.T) {
	t.Parallel()
	k, g, _ := singleSlot(t)
	ctx, ref := t.Context(), script()
	first := k.start(ctx, decode, ref, input(1))
	read(t, g.entered)
	a, b := k.queue(ctx, decode, ref, input(1)), k.queue(ctx, decode, ref, input(2))
	g.release <- nil
	require.NoError(t, read(t, first).err)
	require.Len(t, read(t, g.entered), 3)
	g.release <- errRPC(assert.AnError)
	for _, ch := range []<-chan reply{a, b} {
		r := read(t, ch)
		require.ErrorIs(t, r.err, ErrPoolUnavailable)
		for _, o := range r.out {
			require.ErrorIs(t, o.Err, ErrPoolUnavailable)
		}
	}
}

func TestMergedCallSurvivesHeadCancellation(t *testing.T) {
	t.Parallel()
	k, g, _ := singleSlot(t)
	ref := script()
	first := k.start(t.Context(), decode, ref, input(1))
	read(t, g.entered)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	head := k.queue(ctx, decode, ref, labeled("head", 1))
	left, leave := context.WithCancel(t.Context())
	defer leave()
	gone := k.queue(left, decode, ref, labeled("gone", 1))
	stay := k.queue(t.Context(), decode, ref, labeled("stay", 1))
	g.release <- nil
	require.NoError(t, read(t, first).err)
	require.Len(t, read(t, g.entered), 3)
	// 请求中含有其他调用方的输入，发起者取消不影响它们；等待者可以各自提前返回。
	cancel()
	leave()
	require.ErrorIs(t, read(t, gone).err, context.Canceled)
	g.release <- nil
	requireEcho(t, "stay", 1, read(t, stay))
	requireEcho(t, "head", 1, read(t, head))
	assert.Empty(t, k.c.quota.users)
}

func TestMergedCallersRequeueWhenHeadCannotSend(t *testing.T) {
	t.Parallel()
	cfg := config()
	cfg.MaxInFlightPerTenant, cfg.MaxInFlightPerPool = 1, 1
	g, svc := newGate()
	clk := manualClock()
	k := caller{t, fakeClient(t, cfg, map[string]*server{"p0": svc}, WithClock(clk))}
	ref, q, slots := script(), &k.c.quota, k.c.pools["p0"].slots
	// 直接占住唯一的租户名额与池名额。
	require.True(t, q.join(newTicket(ref, decode, input(1))))
	slots <- struct{}{}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	head := k.queue(ctx, decode, ref, labeled("head", 1))
	read(t, clk.started)
	stay := k.queue(t.Context(), decode, ref, labeled("stay", 1))
	read(t, clk.started)
	// 队首带着另一个调用得到租户名额，随后停在池名额上。
	q.leave(ref.TenantID)
	read(t, clk.started)
	require.Zero(t, k.waiting(ref))
	cancel()
	require.ErrorIs(t, read(t, head).err, context.Canceled)
	<-slots
	require.Len(t, read(t, g.entered), 1)
	g.release <- nil
	requireEcho(t, "stay", 1, read(t, stay))
	assert.Empty(t, q.users)
}

func TestSuspectScriptIsNotMerged(t *testing.T) {
	t.Parallel()
	k, g, _ := singleSlot(t)
	ref := script()
	first := k.start(t.Context(), decode, ref, input(1))
	read(t, g.entered)
	a, b := k.queue(t.Context(), decode, ref, labeled("a", 2)), k.queue(t.Context(), decode, ref, labeled("b", 1))
	k.c.scripts.mu.Lock()
	k.c.scripts.keys[ref].mode = suspect
	k.c.scripts.mu.Unlock()
	g.release <- nil
	require.NoError(t, read(t, first).err)
	require.Len(t, read(t, g.entered), 1, "疑似版本每次只发一条")
	g.release <- nil
	total := 1
	for total < 3 {
		total += len(read(t, g.entered))
		g.release <- nil
	}
	requireEcho(t, "a", 2, read(t, a))
	requireEcho(t, "b", 1, read(t, b))
}

func TestWaitExpiry(t *testing.T) {
	t.Parallel()
	k, g, clk := singleSlot(t)
	ref := script()
	first := k.start(t.Context(), decode, ref, input(1))
	read(t, g.entered)
	late := k.queue(t.Context(), decode, ref, input(1))
	clk.advance(t, 200*time.Millisecond)
	require.ErrorIs(t, read(t, late).err, ErrTenantOverloaded)
	require.Zero(t, k.waiting(ref))
	g.release <- nil
	require.NoError(t, read(t, first).err)
	assert.Empty(t, k.c.quota.users)
}

// 名额在等待超时的同一时刻空出时，放弃者须把名额和已并入的调用都交出去。
func TestGrantRacesWithExpiry(t *testing.T) {
	t.Parallel()
	for name, early := range map[string]bool{"先超时后收到名额": false, "名额与超时同时到达": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			clk := manualClock()
			q := quota{clock: clk, limit: 1, users: make(map[uuid.UUID]*lane)}
			ref := script()
			require.True(t, q.join(newTicket(ref, decode, input(1))))
			head, follower := newTicket(ref, decode, input(1)), newTicket(ref, decode, input(1))
			done := make(chan error, 1)
			go func() {
				_, _, err := q.enter(t.Context(), head, clk.Now().Add(time.Second))
				done <- err
			}()
			read(t, clk.started)
			require.False(t, q.join(follower))
			q.mu.Lock()
			// 持锁期间让等待者先醒来，再在它放弃之前转交名额。
			head.stage, follower.stage = granted, merged
			q.users[ref.TenantID].waiting = nil
			clk.Advance(time.Second)
			if early {
				head.grant <- []*ticket{follower}
			}
			q.mu.Unlock()
			if !early {
				head.grant <- []*ticket{follower}
			}
			require.ErrorIs(t, read(t, done), ErrTenantOverloaded)
			require.True(t, read(t, follower.done).requeue)
			require.Empty(t, q.users, "名额须归还")
		})
	}
}

// 剩余时间容不下合并后的执行预算时，只发出自己的输入。
func TestMergeWithinRemainingBudget(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c := &Client{}
		own, other := newTicket(script(), decode, input(2)), newTicket(script(), decode, input(14))
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		require.Empty(t, c.affordable(ctx, len(own.in), []*ticket{other}))
		require.True(t, (<-other.done).requeue)
		require.Equal(t, []*ticket{other}, c.affordable(t.Context(), len(own.in), []*ticket{other}))
		longer, stop := context.WithTimeout(t.Context(), 2*time.Second)
		defer stop()
		require.Equal(t, []*ticket{other}, c.affordable(longer, len(own.in), []*ticket{other}))
	})
}

func TestCombineKeepsCallerInputs(t *testing.T) {
	t.Parallel()
	a, b := newTicket(script(), decode, labeled("a", 2)), newTicket(script(), decode, labeled("b", 1))
	before := slices.Clone(a.in)
	all := combine(a, []*ticket{b})
	require.Equal(t, []string{"0", "1", "2"}, []string{all[0].ID, all[1].ID, all[2].ID})
	require.Equal(t, "b-0", string(all[2].Data))
	require.Equal(t, before, a.in)
	require.Equal(t, "0", b.in[0].ID)
}
