package ingest

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/nats-io/nats.go/jetstream"
)

// progress 只记一个回收块的已知前缀，不保存计划或直接授予发布许可。
// through 是计划流序号，high 是该范围内可能已有 ingress 头的最大来源序号。
// tip 可以有洞，只能用作下一次向主节点查空之前取得的下界。
type progress struct {
	mu           sync.Mutex
	block        string
	version      uint64
	through, tip uint64
	high         int64
	pending      []span
}

type span struct {
	first, last uint64
}

func (p *progress) committed(first, last uint64, high int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.tip = max(p.tip, last)
	p.high = max(p.high, high)
	if first > p.through+1 {
		// 超出乱序窗口只损失省查机会。未知提交或其他副本的写入不能被越过。
		if len(p.pending) < 64 {
			p.pending = append(p.pending, span{first, last})
		}
		return
	}
	p.advance(last)
}

func (p *progress) advance(last uint64) {
	p.through = max(p.through, last)
	for j := 0; j < len(p.pending); {
		r := p.pending[j]
		if r.first > p.through+1 {
			j++
			continue
		}
		p.through = max(p.through, r.last)
		p.pending[j] = p.pending[len(p.pending)-1]
		p.pending = p.pending[:len(p.pending)-1]
		j = 0
	}
}

func (p *progress) snapshot(block string) (through, tip, version uint64, high int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.block != block {
		p.version++
		p.block, p.through, p.high, p.pending = block, 0, 0, nil
	}
	return p.through, p.tip, p.version, p.high
}

// 跨块重建证据时必须从计划流起点查起。查空后只能覆盖发起请求前已确认的 tip。
func (p *progress) empty(version, tip uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.version == version {
		p.advance(tip)
	}
}

func (s *Store) partition(name string) *planPartition {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.streams[name].partition
}

// IngressProgress 核对本块在已知前缀之后是否还有已提交的首阶段头。
// 仅 ok 时，本次快照中同块大于 high 的开放位置可免去逐条查空。
func (s *Store) IngressProgress(ctx context.Context, g Guard, seq int64) (high int64, ok bool, err error) {
	block, err := blockPrefix(g, seq)
	if err != nil || seq <= g.RetiredThrough {
		return 0, false, ErrInvalid
	}
	stream, err := s.planStream(ctx, g)
	if err != nil {
		return 0, false, err
	}
	name := stream.CachedInfo().Config.Name
	part := s.partition(name)
	permit, err := s.request(ctx, name, "probe")
	if err != nil {
		return 0, false, err
	}
	defer permit.release(1)
	through, tip, version, high := part.progress.snapshot(block)
	_, err = stream.GetMsg(ctx, through+1, jetstream.WithGetMsgSubject(block+"*.ingress.head"))
	switch {
	case errors.Is(err, jetstream.ErrMsgNotFound):
		part.progress.empty(version, tip)
		return high, true, nil
	case err != nil:
		return 0, false, fmt.Errorf("ingest: 核对计划流未决范围: %w", err)
	default:
		return 0, false, nil
	}
}
