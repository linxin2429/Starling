// Package cmdlog 在 leader 任期内为命令全量快照选择严格更大的 revision。
package cmdlog

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/services/data/internal/biz/circuit"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
)

// Query 是单租户、单库和至多 200 个指令 ID 的预读请求。
type Query struct {
	Database      string
	TenantID      uuid.UUID
	Devices, MIDs []uuid.UUID
	Start, End    time.Time
}

// Reader 只返回该批已有的最大 revision。
type Reader interface {
	Revisions(ctx context.Context, q Query) (map[uuid.UUID]int64, error)
}

// Selector 的并发名额由所有分区共享，避免故障时占满 writer 的查询池。
type Selector struct {
	reader  Reader
	breaker *circuit.Breaker
	timeout time.Duration
	slots   chan struct{}
	stale   func(int)
}

// New 创建进程内共享的命令预读器。
func New(r Reader, b *circuit.Breaker, timeout time.Duration, stale func(int)) *Selector {
	return &Selector{reader: r, breaker: b, timeout: timeout, stale: stale, slots: make(chan struct{}, 4)}
}

type group struct {
	db     string
	tenant uuid.UUID
}
type identity struct {
	group
	mid uuid.UUID
}

func unique(rows []ingest.Row) map[group][]int {
	highest := make(map[identity]int)
	for i := range rows {
		r := &rows[i]
		key := identity{group: group{db: r.Target.Database, tenant: r.TenantID}, mid: r.Mid}
		if prev, ok := highest[key]; !ok || rows[prev].Revision < r.Revision {
			highest[key] = i
		}
	}
	groups := make(map[group][]int)
	for key, index := range highest {
		groups[key.group] = append(groups[key.group], index)
	}
	return groups
}

func buildQuery(rows []ingest.Row, key group, indices []int) Query {
	q := Query{Database: key.db, TenantID: key.tenant}
	seen := make(map[uuid.UUID]bool)
	for _, i := range indices {
		r := &rows[i]
		if !seen[r.DeviceID] {
			q.Devices = append(q.Devices, r.DeviceID)
			seen[r.DeviceID] = true
		}
		q.MIDs = append(q.MIDs, r.Mid)
		if q.Start.IsZero() || q.Start.After(r.At) {
			q.Start = r.At
		}
		if q.End.Before(r.At) {
			q.End = r.At
		}
	}
	q.End = q.End.Add(time.Millisecond)
	return q
}

// Filter 先按命令去重，再逐组核对已存快照。任何一次预读失败时整批不写。
func (s *Selector) Filter(ctx context.Context, rows []ingest.Row) ([]ingest.Row, error) {
	call, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	var g errgroup.Group
	g.SetLimit(4)
	keep := make([]bool, len(rows))
	var mu sync.Mutex
	failed := false
	for key, grouped := range unique(rows) {
		for indices := range slices.Chunk(grouped, 200) {
			g.Go(func() error {
				err := s.read(call, rows, keep, key, indices)
				if errors.Is(err, ingest.ErrUnavailable) || errors.Is(err, context.DeadlineExceeded) {
					mu.Lock()
					failed = true
					mu.Unlock()
				}
				return err
			})
		}
	}
	if err := g.Wait(); err != nil {
		if failed {
			s.breaker.Failure(circuit.Read, circuit.Target{})
		}
		return nil, fmt.Errorf("读取命令版本: %w", err)
	}
	s.breaker.Success(circuit.Read)
	selected := make([]ingest.Row, 0, len(rows))
	for i, ok := range keep {
		if ok {
			selected = append(selected, rows[i])
		}
	}
	if s.stale != nil {
		s.stale(len(rows) - len(selected))
	}
	return selected, nil
}

func (s *Selector) read(ctx context.Context, rows []ingest.Row, keep []bool, key group, indices []int) error {
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	case <-ctx.Done():
		return ctx.Err()
	}
	versions, err := s.reader.Revisions(ctx, buildQuery(rows, key, indices))
	if err != nil {
		return fmt.Errorf("命令预读: %w", err)
	}
	for _, i := range indices {
		keep[i] = rows[i].Revision > versions[rows[i].Mid]
	}
	return nil
}
