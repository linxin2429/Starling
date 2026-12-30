package session

import (
	"context"
	"fmt"
	"hash/maphash"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

func TestTableOverlappingConnections(t *testing.T) {
	tab := newTable()
	var session biz.Session
	session.Key = biz.Key{ProductKey: "a1B2c3D4e5F", DeviceName: "dev-0001"}
	session.DeviceID, session.TenantID, session.Fingerprint = idgen.New(), idgen.New(), "device"
	controls := []biz.Control{
		{Action: biz.KickSession, ClientID: session.ClientID()},
		{Action: biz.KickDevice, DeviceID: session.DeviceID},
		{Action: biz.KickTenant, TenantID: session.TenantID},
		{Action: biz.KickCertificate, Fingerprint: session.Fingerprint},
	}
	check := func(want ...*link) {
		t.Helper()
		for _, c := range controls {
			got := tab.targets(c)
			require.Lenf(t, got, len(want), "action=%s", c.Action)
			for _, l := range want {
				require.Truef(t, slices.Contains(got, l), "action=%s", c.Action)
			}
		}
	}
	first, second, third := &link{}, &link{}, &link{}
	tab.pending(first, &biz.Session{}, &session)
	tab.registered(session.Key, first)
	tab.pending(second, &biz.Session{}, &session)
	tab.pending(second, &session, &session)
	check(first, second)
	tab.pending(third, &biz.Session{}, &session)
	tab.pending(second, &session, &session)
	check(first, second, third)
	tab.remove(second, &session)
	check(first, third)
	tab.remove(second, &session)
	check(first, third)
	tab.remove(first, &session)
	check(third)
	tab.registered(session.Key, third)
	check(third)
	tab.remove(third, &session)
	check()
}

func BenchmarkConnectionIndex(b *testing.B) {
	tab := newTable()
	l := &link{}
	l.session.DeviceID, l.session.TenantID = idgen.New(), idgen.New()
	l.session.Key = biz.Key{ProductKey: "a1B2c3D4e5F", DeviceName: "dev-0001"}
	b.ReportAllocs()
	for b.Loop() {
		tab.pending(l, &biz.Session{}, &l.session)
		tab.registered(l.session.Key, l)
		tab.remove(l, &l.session)
	}
}

func TestReviewWhileBusyAndClosing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		l, w := f.online(t)
		require.Len(t, f.due.links, 1)
		f.reviews = make(chan *link, 1)
		f.reviews <- nil
		l.schedule(true)
		f.scheduleDue()
		require.Nil(t, <-f.reviews)
		f.scheduleDue()
		require.Same(t, l, <-f.reviews)
		l.schedule(true)
		l.schedule(true)
		l.review(t.Context())
		require.Len(t, f.due.links, 1)
		f.scheduleDue()
		require.Same(t, l, <-f.reviews)
		l.review(t.Context())
		require.Len(t, f.due.links, 1)
		f.scheduleDue()
		require.Empty(t, f.reviews)
		l.schedule(true)
		require.Same(t, l, <-f.reviews)
		f.onResolve = func() { w.Disconnect(biz.Kicked) }
		l.review(t.Context())
		require.Empty(t, f.due.links)
		synctest.Wait()
		require.Len(t, f.releases, 1)
	})
}

func TestReserveOnSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		l, _ := f.online(t)
		release, err := l.ReservePublish(t.Context(), 65536, time.Time{})
		require.NoError(t, err)
		release()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err = l.ReservePublish(ctx, 65536, time.Time{})
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestReviewHeapOrderAndRemoval(t *testing.T) {
	f := setup(t)
	now := f.clk.Now()
	a, b, c := &link{}, &link{}, &link{}
	f.due.set(a, now.Add(time.Hour))
	f.due.set(b, now.Add(time.Minute))
	f.due.set(c, now)
	f.due.set(a, now.Add(-time.Second))
	f.due.remove(c)
	require.Same(t, a, f.due.take(now))
	require.Nil(t, f.due.take(now))
	require.Same(t, b, f.due.take(now.Add(time.Hour)))
	require.Empty(t, f.due.links)
}

func TestReviewTiesDoNotStarve(t *testing.T) {
	f := setup(t)
	f.reviews = make(chan *link, 1)
	f.reviews <- nil
	links := []*link{
		{hub: f.Hub, state: online},
		{hub: f.Hub, state: online},
		{hub: f.Hub, state: online},
	}
	for _, l := range links {
		l.schedule(true)
	}
	links[1].schedule(true)
	<-f.reviews
	for _, want := range links {
		f.scheduleDue()
		got := <-f.reviews
		require.Same(t, want, got)
		f.reviews <- nil
		got.reviewing = false
		got.schedule(true)
		<-f.reviews
	}
}

func TestReindexHoldsSerialAndRejectsOldSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		l, w := f.online(t)
		batch := f.table.all()
		f.onIndex = func() {
			mu := &f.table.serial[f.table.serialIndex(l.Session().Key)]
			if mu.TryLock() {
				mu.Unlock()
				t.Fatal("写入期间释放了串行锁")
			}
		}
		local := reconcileSnapshot{links: batch}
		require.NoError(t, f.reindex(t.Context(), batch, &local, nil))
		require.Equal(t, 1, local.count)
		require.Equal(t, []bool{true}, local.selected)
		w.Disconnect(biz.Kicked)
		synctest.Wait()
		require.Len(t, f.releases, 1)
		n := f.indexed.Load()
		local = reconcileSnapshot{links: batch}
		require.NoError(t, f.reindex(t.Context(), batch, &local, nil))
		require.Zero(t, local.count)
		require.Equal(t, []bool{false}, local.selected)
		require.Equal(t, n, f.indexed.Load())
	})
}

type comparisonProbe struct {
	*repository
	keys     []biz.Key
	read     func([]biz.Session)
	repaired []biz.Key
}

func (p *comparisonProbe) Index(_ context.Context, _ string, keys []biz.Key) error {
	p.keys = append(p.keys, keys...)
	return nil
}

func (p *comparisonProbe) Mismatches(_ context.Context, batch []biz.Session) ([]biz.Session, error) {
	p.read(batch)
	return batch, nil
}

func (p *comparisonProbe) Reconcile(_ context.Context, s biz.Session) (biz.Status, error) {
	p.repaired = append(p.repaired, s.Key)
	return biz.Registered, nil
}

func TestReconcileReusesBatchAndKeepsIndexedGeneration(t *testing.T) {
	f := setup(t)
	f.opts.ReconcileInterval = 0
	const n = 1001
	for i := range n {
		s := biz.Session{Device: f.device, Epoch: 1, Node: f.opts.Node}
		s.DeviceName = fmt.Sprintf("dev-%08d", i)
		f.table.registered(s.Key, &link{state: online, hub: f.Hub, wire: &socket{}, session: s})
	}
	// 已登记且未写出 CONNACK 的连接需要补索引，但不能参与会话比较。
	waiting := biz.Session{Device: f.device, Epoch: 1, Node: f.opts.Node}
	f.table.registered(waiting.Key, &link{state: registered, hub: f.Hub, wire: &socket{}, session: waiting})
	p := &comparisonProbe{repository: f.repository}
	f.Registry = p
	var first *biz.Session
	var expected []biz.Key
	var sizes []int
	read := 0
	p.read = func(batch []biz.Session) {
		require.Len(t, p.keys, n+1)
		sizes = append(sizes, len(batch))
		if first == nil {
			first = &batch[0]
			expected = slices.DeleteFunc(slices.Clone(p.keys), func(k biz.Key) bool { return k == waiting.Key })
			require.Len(t, expected, n)
			// 第一批读取期间，下一批的两个旧连接分别断开、被接管。
			old := f.table.current(expected[500])
			f.table.remove(old, &old.session)
			next := f.table.current(expected[501]).Session()
			next.Epoch++
			f.table.registered(next.Key, &link{state: online, hub: f.Hub, wire: &socket{}, session: next})
		} else {
			require.True(t, first == &batch[0], "同一轮应复用会话批次缓冲")
		}
		for i := range batch {
			require.Equal(t, expected[read], batch[i].Key)
			require.EqualValues(t, 1, batch[i].Epoch)
			read++
		}
	}
	f.round(t.Context())
	require.Equal(t, []int{500, 500, 1}, sizes)
	require.Len(t, p.repaired, n-2)
	require.Equal(t, expected[:500], p.repaired[:500])
	require.Equal(t, expected[502:], p.repaired[500:])
}

type indexSample struct {
	repository
	table                  *table
	locks, calls, sessions int
}

func (s *indexSample) Index(_ context.Context, _ string, keys []biz.Key) error {
	var used [4096]bool
	for _, k := range keys {
		slot := maphash.Comparable(s.table.seed, k) % uint64(len(s.table.serial))
		if !used[slot] {
			used[slot] = true
			s.locks++
		}
	}
	s.calls++
	s.sessions += len(keys)
	return nil
}

func BenchmarkReindex(b *testing.B) {
	const n = 50000
	clk := clock.NewFake(time.Unix(1, 0))
	r := &indexSample{}
	h := New(Options{LeaseTTL: time.Minute}, Dependencies{
		Clock: clk, Registry: r, Metrics: telemetry.New(prometheus.NewRegistry()),
	})
	h.Renewed(clk.Now())
	r.table = h.table
	for i := range n {
		k := biz.Key{ProductKey: "a1B2c3D4e5F", DeviceName: fmt.Sprintf("dev-%08d", i)}
		l := &link{state: online, hub: h, wire: &socket{}}
		l.session.Key = k
		h.table.registered(k, l)
	}
	b.ReportAllocs()
	for b.Loop() {
		h.round(b.Context())
	}
	if r.sessions != n*b.N || r.calls != 100*b.N {
		b.Fatalf("对账 %d 条，%d 批", r.sessions, r.calls)
	}
	b.ReportMetric(float64(r.locks)/float64(r.calls), "locks/batch")
}

func BenchmarkIdleReviews(b *testing.B) {
	for _, n := range []int{10000, 25000, 50000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			h := New(Options{RecheckRate: 500}, Dependencies{Clock: clock.Real()})
			later := h.Clock.Now().Add(4 * time.Minute)
			for i := range n {
				k := biz.Key{ProductKey: "a1B2c3D4e5F", DeviceName: fmt.Sprintf("dev-%08d", i)}
				l := &link{state: online, hub: h}
				h.due.set(l, later)
				l.session.Key = k
				h.table.registered(k, l)
			}
			b.ReportAllocs()
			for b.Loop() {
				h.scheduleDue()
			}
			if len(h.reviews) > 0 || len(h.due.links) != n || len(h.table.all()) != n {
				b.Fatal("复核改变了未到期会话")
			}
		})
	}
}
