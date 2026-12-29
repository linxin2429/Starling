package dlq

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"math"
	"strconv"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"

	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
)

// 只有实际承接 U/R/E 处理凭证的原消费路径能生成证据。其他消费者投往同一流的重放不算。
func replayWitness(p proof, m *dlq.Message, pub *nats.Msg) (*coverage.ReplayWitness, error) {
	if m.Archive() {
		// 归档不参与来源证明，不得为其登记可修复来源缺口的凭据。
		return nil, nil
	}
	if p.epoch == uuid.Nil || (p.slot.Target == 0 && m.Consumer != "data.data-writer-tdengine") {
		return nil, nil
	}
	if m.Sequence > math.MaxInt64 || !bytes.Equal(m.Body, pub.Data) || m.MID != pub.Header.Get(mq.HeaderID) ||
		m.Subject != pub.Subject || !canonicalID(m.MID) {
		return nil, biz.ErrDLQMessageNotReplayable
	}
	raw, err := json.Marshal(m.Headers, json.Deterministic(true))
	if err != nil {
		return nil, biz.ErrDLQMessageNotReplayable
	}
	body, envelope := sha256.Sum256(m.Body), sha256.Sum256(raw)
	seq, _ := strconv.ParseInt(nats.Header(m.Headers).Get(mq.HeaderDLQSequence), 10, 64)
	o := p.slot.Origin
	return &coverage.ReplayWitness{
		TenantID: uuid.MustParse(m.Tenant), Epoch: p.epoch, MID: uuid.MustParse(m.MID), Stream: p.stream,
		Original: seq, Isolated: int64(m.Sequence), Partition: o.Partition, Uplink: o.Sequence,
		RequirePlan: o.RequirePlan, WireDigest: body[:], EnvelopeDigest: envelope[:],
	}, nil
}

func (s *stream) recordReplay(ctx context.Context, p *preparedReplay, ack mq.PubAck) error {
	if p.witness == nil || ack.Duplicate {
		return nil
	}
	recorder, ok := s.rules.Fence.(interface {
		RecordReplayWitness(context.Context, coverage.ReplayWitness) error
	})
	if !ok {
		return nil
	}
	w := *p.witness
	if ack.Stream != w.Stream || ack.Sequence > math.MaxInt64 || int64(ack.Sequence) <= w.Original {
		return biz.ErrUnavailable
	}
	w.Target = int64(ack.Sequence)
	return recorder.RecordReplayWitness(ctx, w)
}
