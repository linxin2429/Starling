package service

import (
	"math"
	"strconv"
	"strings"

	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

// position 只接受实际投递元数据。转存和重放的物理序号只能证明本轮工作，
// 资格仍绑定原 UPLINK 的分区及位置。原地址和计划正文还须在选择端复验。
func (d decoder) position(m *mq.Message, stream string, seq uint64, e biz.Envelope, pool string) (
	*biz.InputPosition, error,
) {
	if seq == 0 || seq > math.MaxInt64 || !trustedHeaders(m, e) {
		return nil, biz.ErrEnvelopeInvalid
	}
	pos := &biz.InputPosition{PhysicalSequence: int64(seq), Pool: pool, Replay: m.Replay() > 0}
	if pool != "" {
		ref, err := ingest.ParseRetrySource(m.Header)
		if err != nil || stream != mq.StreamScriptRetry || e.Kind != biz.Publish ||
			ref.Epoch != d.sourceEpoch || ref.Partition < 0 || ref.Partition >= d.partitions {
			return nil, biz.ErrEnvelopeInvalid
		}
		pos.Epoch, pos.Partition, pos.Sequence = ref.Epoch, ref.Partition, ref.Sequence
		pos.Phase, pos.Digest = ref.Phase, ref.Digest
		return pos, nil
	}
	return d.uplinkPosition(m, stream, pos)
}

func (d decoder) uplinkPosition(m *mq.Message, stream string, pos *biz.InputPosition) (*biz.InputPosition, error) {
	p, err := strconv.Atoi(strings.TrimPrefix(stream, mq.StreamUplink+"_"))
	if err != nil || p < 0 || p >= d.partitions || stream != mq.PartitionStreamName(mq.StreamUplink, p) ||
		(m.Subject != mq.UplinkSubject(p) && m.Subject != mq.UplinkSimSubject(p)) {
		return nil, biz.ErrEnvelopeInvalid
	}
	pos.Epoch, pos.Partition, pos.Sequence = d.sourceEpoch, p, pos.PhysicalSequence
	if pos.Replay {
		ref, parseErr := ingest.ParseReplaySource(m.Header)
		switch {
		case parseErr != nil || ref.Epoch != pos.Epoch:
			return nil, biz.ErrEnvelopeInvalid
		case ref.Partition == d.partitions+p:
			// 来源是原始日志的分区，那里没有处理计划，按新到达的上行处理。
			pos.Replay, pos.Detached = false, true
		case ref.Partition != p || ref.Sequence >= pos.PhysicalSequence:
			return nil, biz.ErrEnvelopeInvalid
		default:
			pos.Sequence = ref.Sequence
		}
	} else if ingest.HasSourceHeaders(m.Header) {
		return nil, biz.ErrEnvelopeInvalid
	}
	return pos, nil
}

func trustedHeaders(m *mq.Message, e biz.Envelope) bool {
	if e.InvalidSource || !e.ValidIngestIdentity() || !canonicalIdentity(m) {
		return false
	}
	source := mq.SourceOf("connector")
	if e.Simulated {
		source = mq.SourceOf("device")
	}
	mid := e.MID.String()
	msgID := mid
	if replay, ok := m.Header[mq.HeaderReplay]; ok {
		n := m.Replay()
		if n <= 0 || len(replay) != 1 || replay[0] != strconv.Itoa(n) {
			return false
		}
		msgID += "-r" + replay[0]
	}
	for k, expected := range map[string]string{
		mq.HeaderID: mid, mq.HeaderMsgID: msgID, mq.HeaderSource: source, mq.HeaderType: mq.CETypeUplinkReceived,
		mq.HeaderSpecVersion: mq.SpecVersion, mq.HeaderContentType: mq.ContentTypeProto,
		mq.HeaderTenant: e.TenantID.String(), mq.HeaderTime: e.ReceiveTime.UTC().Format(mq.TimeLayout),
	} {
		if values := m.Header[k]; len(values) != 1 || values[0] != expected {
			return false
		}
	}
	return true
}

// canonicalIdentity 拒绝大小写混用和同名多值，避免读取和转存选择了不同的来源头。
func canonicalIdentity(m *mq.Message) bool {
	for k, values := range m.Header {
		switch k {
		case mq.HeaderID, mq.HeaderSource, mq.HeaderType, mq.HeaderTenant, mq.HeaderTime,
			mq.HeaderSpecVersion, mq.HeaderContentType, mq.HeaderReplay, mq.HeaderMsgID:
			if len(values) != 1 {
				return false
			}
		default:
			if strings.HasPrefix(strings.ToLower(k), "ce-") || strings.EqualFold(k, mq.HeaderReplay) ||
				strings.EqualFold(k, mq.HeaderMsgID) {
				return false
			}
		}
	}
	return true
}
