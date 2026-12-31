package dlq

import (
	"context"
	"math"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz"
)

// CheckEvent 只允许重发本代已接收的物理事件。已落盘事件按原文验证，后续计划退役不撤销该事实。
func (g ReplayGuard) CheckEvent(ctx context.Context, epoch uuid.UUID, stream string, seq int64, m *mq.Message) error {
	ev := new(eventv1.DeviceEvent)
	if seq <= 0 || proto.Unmarshal(m.Data, ev) != nil {
		return biz.ErrDLQMessageNotReplayable
	}
	if err := g.verifyPosition(ctx, epoch, stream, seq); err != nil {
		return err
	}
	if p := ev.GetProperty(); p != nil {
		if p.GetSourcePartition() > math.MaxInt32 {
			return biz.ErrDLQMessageNotReplayable
		}
		u := mq.PartitionStreamName(mq.StreamUplink, int(p.GetSourcePartition()))
		return g.verifyPosition(ctx, epoch, u, p.GetSourceSeq())
	}
	return nil
}

// CheckPosition 核对位置属于本代已登记的物理流，且该流没有重建。
func (g ReplayGuard) CheckPosition(ctx context.Context, epoch uuid.UUID, stream string, seq int64) error {
	return g.verifyPosition(ctx, epoch, stream, seq)
}

func (g ReplayGuard) verifyPosition(ctx context.Context, epoch uuid.UUID, stream string, seq int64) error {
	created, err := g.PositionCreated(ctx, epoch, stream, seq)
	if err != nil {
		return err
	}
	s, err := g.Conn.JetStream().Stream(ctx, stream)
	if err != nil {
		return biz.ErrUnavailable.WithCause(err)
	}
	info := s.CachedInfo()
	if !info.Created.Truncate(time.Microsecond).Equal(created) || info.State.Lost != nil ||
		info.State.LastSeq > math.MaxInt64 || int64(info.State.LastSeq) < seq {
		return biz.ErrDLQMessageNotReplayable
	}
	return nil
}
