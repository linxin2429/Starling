package reaper

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

const (
	first  = "TestKey1.dev1"
	second = "TestKey1.dev2"
	third  = "TestKey1.dev3"
	fourth = "TestKey1.dev4"
)

type election func(context.Context, func(context.Context) error) error

func (e election) Run(ctx context.Context, lead func(context.Context) error) error {
	return e(ctx, lead)
}

type store struct {
	mu         sync.Mutex
	leases     []biz.Lease
	failure    string
	reads      int
	tombstones []string
	pages      map[string][][]string
	entries    map[string]biz.Lookup
	scanned    []string
	released   []biz.Session
	unindexed  []string
	finished   []string
	remaining  int64
}

func (s *store) fail(op string) error {
	if s.failure == op {
		return errors.New(op)
	}
	return nil
}

func (s *store) Observe(context.Context) ([]biz.Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads++
	return append([]biz.Lease(nil), s.leases...), s.fail("observe")
}

func (s *store) Tombstone(_ context.Context, node string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tombstones = append(s.tombstones, node)
	if err := s.fail("tombstone"); err != nil {
		return false, err
	}
	if s.failure == "renewed" {
		return false, nil
	}
	for i := range s.leases {
		if s.leases[i].Node == node {
			s.leases[i].Reaped = true
		}
	}
	return true, nil
}

func (s *store) Scan(_ context.Context, node string, cursor uint64) ([]string, uint64, error) {
	s.scanned = append(s.scanned, node)
	pages := s.pages[node]
	if len(pages) == 0 || s.failure == "scan" {
		return nil, 0, s.fail("scan")
	}
	next := cursor + 1
	if next == uint64(len(pages)) {
		next = 0
	}
	return pages[cursor], next, nil
}

func (s *store) LookupMany(_ context.Context, keys []biz.Key) ([]biz.Lookup, error) {
	if err := s.fail("lookup"); err != nil {
		return nil, err
	}
	if s.failure == "short" {
		return nil, nil
	}
	out := make([]biz.Lookup, len(keys))
	var partial error
	for i, key := range keys {
		out[i] = s.entries[key.ClientID()]
		if out[i].Err != nil {
			partial = out[i].Err
		}
	}
	return out, partial
}

func (s *store) ReleaseReaped(_ context.Context, node string, confirmed []biz.Session, stale []biz.Key) (int, error) {
	if s.failure == "release" || s.failure == "unindex" {
		return 0, errors.New(s.failure)
	}
	for i := range confirmed {
		s.released = append(s.released, confirmed[i])
		delete(s.entries, confirmed[i].ClientID())
	}
	for _, k := range stale {
		s.unindexed = append(s.unindexed, node+"/"+k.ClientID())
	}
	return len(confirmed), nil
}

func (s *store) FinishReaping(_ context.Context, node string) (int64, error) {
	s.finished = append(s.finished, node)
	return s.remaining, s.fail("finish")
}

type publisher struct {
	futures map[string]chan error
	sent    []biz.Session
	expired []time.Time
}

func (p *publisher) PublishReaped(_ context.Context, s biz.Session, expired time.Time) <-chan error {
	p.sent = append(p.sent, s)
	p.expired = append(p.expired, expired)
	if ch, ok := p.futures[s.ClientID()]; ok {
		return ch
	}
	ch := make(chan error, 1)
	ch <- nil
	return ch
}

type fixture struct {
	*Reaper
	clk *clock.Fake
	reg *store
	pub *publisher
	log bytes.Buffer
}

func newFixture() *fixture {
	f := &fixture{
		clk: clock.NewFake(time.Unix(1_740_000_000, 0)),
		reg: &store{pages: map[string][][]string{}, entries: map[string]biz.Lookup{}},
		pub: &publisher{futures: map[string]chan error{}},
	}
	f.Reaper = New(conf.Reaper{Interval: 5 * time.Second, Rate: 1700, Inflight: 512}, 15*time.Second, Dependencies{
		Registry: f.reg, Publisher: f.pub, Clock: f.clk, Metrics: telemetry.New(prometheus.NewRegistry()),
		Logger:  telemetry.NewLogger(slog.New(slog.NewJSONHandler(&f.log, nil)), f.clk),
		Elector: election(func(ctx context.Context, lead func(context.Context) error) error { return lead(ctx) }),
	})
	return f
}

func (f *fixture) own(node, id string, epoch int64) {
	f.reg.entries[id] = biz.Lookup{Found: true, Session: biz.Session{
		Node: node, Epoch: epoch, MQTTVersion: "5", RemoteAddr: "local",
	}}
}
