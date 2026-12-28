package server

import (
	"context"
	"fmt"

	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/health"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
	"github.com/linxin2429/Starling/services/processor/internal/data"
)

// evidence 使用原身份和额外连接保护计划及凭证的在途名额。激活清单只作交叉校验，
// 防止挂错旧卷后从该卷自行选用错误的代次或块长。
func (w *wiring) evidence(ctx context.Context, pub *data.Publisher, gates []*biz.Gate) (biz.Ingest, error) {
	cfg := w.cfg.Ingest
	if cfg.SourceEpoch == "" {
		return nil, nil
	}
	base, err := ingest.ReadBaseline(cfg.BaselinePath)
	if err != nil {
		return nil, fmt.Errorf("processor: 读取来源激活清单: %w", err)
	}
	c := w.cfg.NATS
	c.Name += "-ingest"
	c.AsyncMaxPending = data.IngestPending
	a := w.app
	tech, err := mq.Connect(ctx, c, mq.WithLogger(a.Logger()), mq.WithClock(a.Clock()),
		mq.WithNATSOptions(nats.ReconnectBufSize(-1)),
		mq.WithRegisterer(prometheus.WrapRegistererWithPrefix("processor_ingest_", a.Metrics())))
	if err != nil {
		return nil, fmt.Errorf("processor: 连接上行技术流: %w", err)
	}
	a.OnStop("processor-ingest-nats", tech.Close)
	a.Health().Register(health.Func("processor-ingest-nats", tech.Checker().Check))
	proofs, err := data.NewIngest(ctx, tech, pub, data.IngestOptions{
		Sources: ingest.ReceiptConfig{
			Epoch: cfg.SourceEpoch, Partitions: c.Partitions, ScriptPools: w.cfg.Script.PoolNames(),
		},
		BlockSize: cfg.BlockSize, Slot: int(cfg.VerifySlot), Gates: gates, Baseline: base,
		Business: w.conn, Replicas: cfg.Replicas,
	})
	if err != nil {
		return nil, fmt.Errorf("processor: 核对上行技术流: %w", err)
	}
	a.Add(proofs)
	a.Health().Register(proofs)
	a.OnStop("processor-receipts", proofs.Drain)
	return proofs, nil
}
