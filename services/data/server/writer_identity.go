package server

import (
	"context"
	"errors"
	"fmt"

	"github.com/linxin2429/Starling/pkg/latest"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

func baseSequence(positions []proof.Position) []int64 {
	base := make([]int64, len(positions))
	for n, p := range positions {
		base[n] = p.LastSeq
	}
	return base
}

func (l *checkpointLoop) bind(ctx context.Context, w *latest.Writer) error {
	l.writer = w
	current, err := l.inspector.WriterIdentity(ctx)
	if err != nil {
		return fmt.Errorf("核实预置写入订阅和激活流身份: %w", err)
	}
	if err = l.journal.BindWriter(ctx, current); err != nil {
		return fmt.Errorf("核实写入链摘要: %w", err)
	}
	l.expected = current
	return nil
}

// 每个副本独立复核来源。短暂无法访问主库不阻挡可独立证明的实时值，
// 已知流代、时间线或持久订阅身份失效则封闭当前句柄，覆盖在途批次和回填。
func (l *checkpointLoop) probe(ctx context.Context) error {
	if l.invalid {
		return l.freeze(ctx, coverage.ErrIdentity)
	}
	current, err := l.inspector.WriterIdentity(ctx)
	if err == nil && current != l.expected {
		err = coverage.ErrIdentity
	}
	if errors.Is(err, coverage.ErrIdentity) {
		return l.freeze(ctx, err)
	}
	l.unit.live.Set("writer_identity", err != nil)
	if err != nil {
		return err
	}
	err = l.journal.Probe(ctx)
	if errors.Is(err, coverage.ErrIdentity) || errors.Is(err, biz.ErrCoverageIncomplete) {
		return l.freeze(ctx, err)
	}
	return err
}

func (l *checkpointLoop) freeze(ctx context.Context, err error) error {
	if !l.invalid {
		l.invalid = true
		l.writer.StopSigning()
		l.unit.live.Set("writer_identity", true)
		l.pause(true)
		l.unit.metrics.CoverageGap(ctx, "ingest", "epoch")
	}
	return errors.Join(err, l.journal.Block(ctx, true))
}
