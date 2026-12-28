package workflow

import (
	"context"
	"errors"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// ArchiveEpoch 记录首次发布前的流世代，避免以重建后的同序号消息推断原件是否丢失。
func ArchiveEpoch(bus *mq.Conn) outbox.ArchiveEpoch {
	return func(ctx context.Context) (int64, error) {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		stream, err := bus.JetStream().Stream(ctx, mq.StreamRuleExec)
		if err != nil {
			return 0, err
		}
		return streamEpoch(stream.CachedInfo())
	}
}

func streamEpoch(i *jetstream.StreamInfo) (int64, error) {
	if i == nil || i.Config.Name != mq.StreamRuleExec || i.Config.Retention != jetstream.WorkQueuePolicy ||
		len(i.Config.Subjects) != 1 || i.Config.Subjects[0] != mq.RuleExecFilter() || i.Created.UnixNano() <= 0 {
		return 0, corrupt()
	}
	return i.Created.UnixNano(), nil
}

func writerReady(i *jetstream.ConsumerInfo) bool {
	if i == nil || i.Stream != mq.StreamRuleExec || i.Name != "data-rule-exec" ||
		i.Config.Durable != i.Name || i.Config.AckPolicy != jetstream.AckExplicitPolicy ||
		i.Paused || i.NumAckPending < 0 || i.Config.MaxAckPending <= i.NumAckPending {
		return false
	}
	// 先为全部原流待取消息保留拉取和确认位置，每个等待请求只按一条计算。
	// 仍有余量才可补发，其他租户少量新到记录不能长期阻止已确证的单键修复。
	spare := min(i.NumWaiting, i.Config.MaxAckPending-i.NumAckPending)
	if spare <= 0 || i.NumPending >= uint64(spare) {
		return false
	}
	return (i.Config.FilterSubject == mq.RuleExecFilter() && len(i.Config.FilterSubjects) == 0) ||
		(i.Config.FilterSubject == "" && len(i.Config.FilterSubjects) == 1 &&
			i.Config.FilterSubjects[0] == mq.RuleExecFilter())
}

// Absent 只认可同一世代的原件和最近已确认补发位置均确定缺失。
// 即使有其他租户积压，也按本键查证。重建、未知位置或不一致的流头都保留原件。
func (r *Remote) Absent(ctx context.Context, p wf.Replay) (bool, error) {
	tenant, err := idgen.Parse(p.TenantID)
	if err != nil || p.Subject != mq.RuleExecSubject(tenant) || p.StreamEpoch <= 0 || p.StreamSequence <= 0 ||
		(!p.ReplayedAt.IsZero() && p.ReplaySequence <= 0) {
		return false, corrupt()
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	stream, err := r.Bus.JetStream().Stream(ctx, mq.StreamRuleExec)
	if err != nil {
		return false, err
	}
	if err := verifyEpoch(stream.CachedInfo(), p); err != nil {
		return false, err
	}
	for _, seq := range []int64{p.StreamSequence, p.ReplaySequence} {
		if seq == 0 {
			continue
		}
		missing, lookupErr := positionMissing(ctx, stream, p, seq)
		if lookupErr != nil || !missing {
			return false, lookupErr
		}
	}
	latest, err := stream.Info(ctx)
	if err != nil {
		return false, err
	}
	if err := verifyEpoch(latest, p); err != nil {
		return false, err
	}
	return true, nil
}

func verifyEpoch(i *jetstream.StreamInfo, p wf.Replay) error {
	epoch, err := streamEpoch(i)
	last := max(p.StreamSequence, p.ReplaySequence)
	if err != nil || epoch != p.StreamEpoch || last <= 0 || i.State.LastSeq < uint64(last) {
		return corrupt()
	}
	return nil
}

func positionMissing(ctx context.Context, stream jetstream.Stream, p wf.Replay, seq int64) (bool, error) {
	if seq <= 0 {
		return false, corrupt()
	}
	msg, err := stream.GetMsg(ctx, uint64(seq))
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if msg == nil || msg.Sequence != uint64(seq) || msg.Subject != p.Subject || msg.Header.Get(mq.HeaderID) != p.ID ||
		wireDigest(msg.Data) != p.Digest {
		return false, corrupt()
	}
	return false, nil
}
