package data

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
)

var errIdentityChanged = errors.Join(mq.ErrStreamMismatch, errors.New("processor: 物理来源已改变"))

// Verify 校验实际连接上的流和激活清单。两个连接必须各自取得完整匹配结果。
func (cfg IngestOptions) Verify(ctx context.Context, js jetstream.JetStream) error {
	n, b := cfg.Sources.Partitions, cfg.Baseline
	epoch, err := idgen.Parse(cfg.Sources.Epoch)
	if err != nil || cfg.Sources.Epoch != b.Epoch || cfg.BlockSize != b.BlockSize || n != len(b.Uplink) {
		return mq.ErrStreamMismatch
	}
	if err := b.Validate(); err != nil {
		return err
	}
	o := mq.StreamOptions{Replicas: cfg.Replicas}
	streams := make([]jetstream.StreamConfig, 0, 3+3*n)
	streams = append(streams, mq.ProcGuardStream(epoch, o), mq.IngestReceiptsStream(o), mq.ScriptRetryStream(o))
	for p := range n {
		streams = append(streams, mq.ProcPlanStream(epoch, p, o), mq.UplinkStream(p, o), mq.EventsStream(p, o))
	}
	if err := mq.VerifyStreams(ctx, js, streams...); err != nil {
		return err
	}
	sets := [][]ingest.Position{b.Uplink, b.Plans, b.Events, {b.ScriptRetry, b.GuardStream, b.Receipts}}
	for _, set := range sets {
		for _, position := range set {
			if err := verifySource(ctx, js, position, cfg.Replicas); err != nil {
				return err
			}
		}
	}
	return nil
}

func verifySource(ctx context.Context, js jetstream.JetStream, pos ingest.Position, replicas int) error {
	s, err := js.Stream(ctx, pos.Name)
	if err != nil {
		return fmt.Errorf("processor: 读取来源流 %s: %w", pos.Name, err)
	}
	info := s.CachedInfo()
	if info.Config.Replicas != replicas {
		return fmt.Errorf("%w: 流 %s 副本数应为 %d", mq.ErrStreamMismatch, pos.Name, replicas)
	}
	if (pos.Name == mq.StreamIngestReceipts || pos.Name == mq.StreamProcGuard) && info.Config.MaxBytes <= 0 {
		return fmt.Errorf("%w: 流 %s 缺少独立配额", mq.ErrStreamMismatch, pos.Name)
	}
	if info.State.Lost != nil || !info.Created.Equal(pos.CreatedAt) || info.State.LastSeq > math.MaxInt64 ||
		int64(info.State.LastSeq) < pos.LastSeq {
		return fmt.Errorf("%w: 流 %s 创建身份或位序与激活清单不符", errIdentityChanged, pos.Name)
	}
	return nil
}
