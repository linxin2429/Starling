package ingress

import (
	"context"
	"errors"
	"fmt"

	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

// VerifyMaintenance 在维护身份上实时核对控制流和各计划流，拒绝同名重建、倒退和跨集群维护。
func (i *Inspector) VerifyMaintenance(ctx context.Context) error {
	if i.Maintainer == nil || i.Conn.NATS().ConnectedClusterName() != i.Maintainer.NATS().ConnectedClusterName() {
		return coverage.ErrIdentity
	}
	b := i.Baseline
	epoch, err := idgen.Parse(b.Epoch)
	if err != nil {
		return coverage.ErrEvidence
	}
	opts := mq.StreamOptions{Replicas: i.Replicas}
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(16)
	for p := range b.Plans {
		group.Go(func() error {
			return i.checkStore(ctx, &stream{Position: b.Plans[p], Config: mq.ProcPlanStream(epoch, p, opts)})
		})
	}
	group.Go(func() error {
		return i.checkStore(ctx, &stream{Position: b.GuardStream, Config: mq.ProcGuardStream(epoch, opts)})
	})
	return group.Wait()
}

func (i *Inspector) checkStore(ctx context.Context, expected *stream) error {
	s, err := i.Maintainer.JetStream().Stream(ctx, expected.Position.Name)
	if err != nil {
		return err
	}
	info := s.CachedInfo()
	if _, err = i.leader(info.TimeStamp, info.Cluster); err != nil {
		return err
	}
	if err = checkStream(expected, info); err != nil {
		return fmt.Errorf("核对技术流 %s: %w", expected.Position.Name, err)
	}
	if info.State.Consumers != 0 {
		return errors.New("计划与边界存储不允许挂载消费者")
	}
	return checkConditional(&expected.Config, &info.Config, len(i.Baseline.Plans))
}

func checkConditional(want, got *jetstream.StreamConfig, partitions int) error {
	if !got.DenyDelete || got.DenyPurge != want.DenyPurge || got.AllowDirect ||
		got.MaxMsgsPerSubject != 1 || got.DiscardNewPerSubject != want.DiscardNewPerSubject ||
		got.MaxMsgs > 0 || got.AllowMsgTTL || got.AllowRollup {
		return errors.New("技术流未保持条件写入和精确回收约束")
	}
	if want.Name == mq.StreamProcGuard {
		reserve := max(16<<20, int64(partitions)*(mq.ProcGuardSlots+1)*mq.ProcGuardMaxMsgSize*2)
		if got.MaxMsgSize != mq.ProcGuardMaxMsgSize || (got.MaxBytes > 0 && got.MaxBytes < reserve) {
			return errors.New("关闭边界容量或头部限制异常")
		}
	}
	return nil
}
