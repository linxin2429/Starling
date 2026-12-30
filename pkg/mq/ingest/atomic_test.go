package ingest

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
)

func TestIngressProgress(t *testing.T) {
	s := newStore(t)
	g := initial(t, s, 0)
	checkProgress(t, s, NewStoreFromJS(s.js), g)
}

func checkProgress(t *testing.T, s, old *Store, g Guard) {
	t.Helper()
	ctx := t.Context()
	probe := func(n int64, want bool, high int64) {
		t.Helper()
		top, ok, err := s.IngressProgress(ctx, g, n)
		require.NoError(t, err)
		require.Equal(t, want, ok)
		if ok {
			require.Equal(t, high, top)
		}
	}
	put := func(store *Store, n int64) {
		t.Helper()
		_, err := store.Select(ctx, g, n, "ingress", []byte{byte(n)})
		require.NoError(t, err)
	}
	probe(1, true, 0)
	put(s, 2)
	probe(1, true, 2)
	// 另一副本先选 4，本机后选 3。只看本机最大来源序号会把 4 当作首次输入。
	put(old, 4)
	put(s, 3)
	probe(4, false, 0)
	_, ok, err := old.IngressProgress(ctx, g, 1)
	require.NoError(t, err)
	require.False(t, ok)
	probe(5, true, 0)
	put(s, 6)
	probe(7, true, 6)
	probe(4, false, 0)
	closed, err := s.AdvanceGuard(ctx, g, 4)
	require.NoError(t, err)
	_, err = s.Purge(ctx, closed, 1, 4)
	require.NoError(t, err)
	_, _, err = s.IngressProgress(ctx, closed, 4)
	require.ErrorIs(t, err, ErrInvalid)
	probe(6, false, 0)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err = s.IngressProgress(canceled, g, 7)
	require.ErrorIs(t, err, context.Canceled)
}

func TestProgressCannotJumpGaps(t *testing.T) {
	var p progress
	p.snapshot("a")
	p.committed(4, 5, 9)
	through, tip, version, high := p.snapshot("a")
	require.Zero(t, through)
	require.EqualValues(t, 5, tip)
	require.EqualValues(t, 9, high)
	p.committed(1, 3, 10)
	through, _, _, high = p.snapshot("a")
	require.EqualValues(t, 5, through)
	require.EqualValues(t, 10, high)
	p.snapshot("b")
	p.snapshot("a")
	p.empty(version, tip)
	through, _, _, _ = p.snapshot("a")
	require.Zero(t, through)
}

func TestAtomicHeadSelection(t *testing.T) {
	s := newStore(t)
	g := initial(t, s, 0)
	checkAtomicHeads(t, s, NewStoreFromJS(s.js), g)
}

func checkAtomicHeads(t *testing.T, s, reader *Store, g Guard) {
	t.Helper()
	ctx := t.Context()
	stream, err := s.planStream(ctx, g)
	require.NoError(t, err)
	name := stream.CachedInfo().Config.Name
	require.True(t, stream.CachedInfo().Config.AllowAtomicPublish)
	p := s.partition(name)
	clk := clock.NewFake(time.Unix(1, 0))
	s.atomicConn, s.clock = s.js.Conn(), clk
	defer func() { s.atomicConn, s.clock, s.blocked = nil, clock.Real(), nil }()
	type result struct {
		plan Plan
		err  error
		read int
	}
	submit := func(one, two int64) (result, result) {
		t.Helper()
		out := make(chan result, 2)
		for _, n := range []int64{one, two} {
			go func() {
				var size int
				plan, selectErr := s.Select(ctx, g, n, "ingress", []byte{byte(n), 1}, func(bytes int) error {
					size = bytes
					return nil
				})
				out <- result{plan, selectErr, size}
			}()
		}
		require.Eventually(t, func() bool {
			p.queue.mu.Lock()
			defer p.queue.mu.Unlock()
			b := p.queue.current[ctx.Done()]
			return b != nil && len(b.heads) == 2 && clk.Waiters() > 0
		}, 5*time.Second, time.Millisecond)
		clk.Advance(headWait)
		a, b := <-out, <-out
		if b.plan.Sequence == one {
			return b, a
		}
		return a, b
	}
	a, b := submit(1, 2)
	require.NoError(t, a.err)
	require.NoError(t, b.err)
	require.Zero(t, a.read+b.read)
	require.NoError(t, s.Verify(ctx, g, 0, []Plan{a.plan, b.plan}))
	for _, got := range []*Plan{&a.plan, &b.plan} {
		old, found, err := reader.Lookup(ctx, g, got.Sequence, "ingress")
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, *got, old)
		record, err := stream.GetLastMsgForSubject(ctx, got.key.base+".head")
		require.NoError(t, err)
		require.NotEmpty(t, record.Header.Get("Nats-Batch-Id"))
		require.Equal(t, "0", record.Header.Get(jetstream.ExpectedLastSubjSeqHeader))
	}
	// 另一副本写过 3，重叠批次 3、4 必须整体失败。只能恢复 3 的原字节。
	winner, err := reader.Select(ctx, g, 3, "ingress", []byte("first"))
	require.NoError(t, err)
	a, b = submit(3, 4)
	require.NoError(t, a.err)
	require.Equal(t, winner, a.plan)
	require.Error(t, b.err)
	require.True(t, errors.Is(b.err, ErrConflict) || errors.Is(b.err, ErrAmbiguous))
	_, found, err := reader.Lookup(ctx, g, 4, "ingress")
	require.NoError(t, err)
	require.False(t, found)
	_, err = reader.Select(ctx, g, 4, "ingress", []byte("retry"))
	require.NoError(t, err)

	// 真实批次已提交但发布者收不到确认。两项必须各自读回，接管者也能找到同一份原文。
	s.atomicConn = lostCommit{s.js.Conn()}
	a, b = submit(5, 6)
	require.NoError(t, a.err)
	require.NoError(t, b.err)
	require.Equal(t, 2, a.read)
	require.Equal(t, 2, b.read)
	next := NewStoreFromJS(reader.js)
	for _, item := range []*result{&a, &b} {
		plan, ok, err := next.Lookup(ctx, g, item.plan.Sequence, "ingress")
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, item.plan, plan)
	}
	require.NoError(t, next.Verify(ctx, g, 1, []Plan{a.plan, b.plan}))

	var offline atomic.Bool
	s.blocked = offline.Load
	s.atomicConn = disconnectBeforeCommit{s.js.Conn(), &offline}
	a, b = submit(7, 8)
	require.ErrorIs(t, a.err, mq.ErrStreamMismatch)
	require.ErrorIs(t, b.err, mq.ErrStreamMismatch)
	for _, n := range []int64{7, 8} {
		_, ok, err := reader.Lookup(ctx, g, n, "ingress")
		require.NoError(t, err)
		require.False(t, ok)
	}
}

type lostCommit struct{ atomicPublisher }

func (c lostCommit) RequestMsgWithContext(ctx context.Context, msg *nats.Msg) (*nats.Msg, error) {
	if _, err := c.atomicPublisher.RequestMsgWithContext(ctx, msg); err != nil {
		return nil, err
	}
	return nil, nats.ErrTimeout
}

type disconnectBeforeCommit struct {
	atomicPublisher
	offline *atomic.Bool
}

func (c disconnectBeforeCommit) PublishMsg(msg *nats.Msg) error {
	err := c.atomicPublisher.PublishMsg(msg)
	c.offline.Store(true)
	return err
}

func TestAtomicAckIdentity(t *testing.T) {
	for _, wire := range []string{
		`{}`, `{"stream":"s","seq":2}`, `{"stream":"s","seq":1,"batch":"b","count":2}`,
		`{"stream":"s","seq":2,"batch":"b","count":1}`, `{"stream":"s","seq":2,"batch":"b","count":2,"duplicate":true}`,
		`{"stream":"x","seq":2,"batch":"b","count":2}`, `{"stream":"s","seq":2,"batch":"x","count":2}`,
		`{"stream":"s","seq":2,"batch":"b","count":2,"count":2}`,
	} {
		_, err := checkBatchAck([]byte(wire), "s", "b", 2)
		require.ErrorIs(t, err, ErrAmbiguous, wire)
	}
	_, err := checkBatchAck([]byte(`{"error":{"code":400,"err_code":10071}}`), "s", "b", 2)
	require.ErrorIs(t, err, ErrConflict)
}

func TestIOIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewStoreFromJS(nil)
		for _, name := range []string{"a", "b", "c"} {
			s.streams[name] = binding{partition: &planPartition{reads: make(permits, readSlots/2), writes: make(permits, writeSlots/2)}}
		}
		require.Equal(t, maxConcurrent, cap(s.reads)+cap(s.writes)+cap(s.control)+cap(s.verifies))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		held := make([]ioPermit, 0, readSlots+writeSlots)
		for _, op := range []string{"read", "write"} {
			n := readSlots / 2
			if op == "write" {
				n = writeSlots / 2
			}
			for _, name := range []string{"a", "b"} {
				for range n {
					permit, err := s.request(ctx, name, op)
					require.NoError(t, err)
					held = append(held, permit)
				}
			}
		}
		wait := make(chan error, 2)
		for _, name := range []string{"a", "c"} {
			go func() { _, err := s.request(ctx, name, "read"); wait <- err }()
		}
		synctest.Wait()
		require.Empty(t, wait)
		v, err := s.request(ctx, mq.StreamProcGuard, "verify")
		require.NoError(t, err)
		v.release(1)
		cancel()
		for range 2 {
			require.ErrorIs(t, <-wait, context.Canceled)
		}
		for _, x := range held {
			x.release(1)
		}
		require.Empty(t, s.partition("c").reads)
		require.Empty(t, s.reads)
		require.Empty(t, s.writes)
	})
}

func TestHeadBatchHasOneCancellationScope(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewStoreFromJS(nil)
		s.streams["x"] = binding{partition: &planPartition{writes: make(permits, 1)}}
		later, stop := context.WithTimeout(t.Context(), time.Minute)
		earlier, expire := context.WithTimeout(t.Context(), time.Second)
		key := planKey{stream: "x"}
		a, b := make(chan error, 1), make(chan error, 1)
		go func() { a <- s.writeHead(later, key, inlineHead{seq: 1}) }()
		synctest.Wait()
		go func() { b <- s.writeHead(earlier, key, inlineHead{seq: 2}) }()
		synctest.Wait()
		expire()
		synctest.Wait()
		exited := len(b) == 1
		stop()
		require.ErrorIs(t, <-a, context.Canceled)
		require.ErrorIs(t, <-b, context.Canceled)
		require.True(t, exited)
	})
}
