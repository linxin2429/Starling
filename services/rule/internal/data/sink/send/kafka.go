package send

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"slices"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/linxin2429/Starling/pkg/egress"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// 仅借用 kmsg 的格式编解码。没有 SDK 重连、后台缓冲、元数据轮询或 SASL 回调。
func kafkaRequest(s *session, id int32, r kmsg.Request, response kmsg.Response) error {
	f := kmsg.NewRequestFormatter(kmsg.FormatterClientID("starling"))
	if err := s.write(f.AppendRequest(nil, r, id)); err != nil {
		return err
	}
	raw, err := s.read(4)
	if err != nil {
		return err
	}
	payload, err := s.read(int(binary.BigEndian.Uint32(raw)))
	if err != nil || len(payload) < 4 || id < 0 || binary.BigEndian.Uint32(payload) != uint32(id) {
		return errFrame
	}
	body := payload[4:]
	if r.IsFlexible() {
		// 只接收当前支持的无附加标签响应头。
		if len(body) == 0 || body[0] != 0 {
			return errFrame
		}
		body = body[1:]
	}
	response.SetVersion(r.GetVersion())
	if err := response.ReadFrom(body); err != nil {
		return errFrame
	}
	return nil
}

type broker struct {
	host      string
	partition int32
}

func selectBroker(m *biz.Material, meta *kmsg.MetadataResponse) (broker, error) {
	d := &m.Config
	if len(meta.Topics) != 1 || len(meta.Brokers) == 0 || len(meta.Brokers) > len(d.Brokers)+1 {
		return broker{}, egress.ErrBlocked
	}
	hosts := make(map[int32]string, len(meta.Brokers))
	for _, b := range meta.Brokers {
		if int(b.Port) != d.Port || b.Host != d.Host && !slices.Contains(d.Brokers, b.Host) || hosts[b.NodeID] != "" {
			return broker{}, egress.ErrBlocked
		}
		hosts[b.NodeID] = b.Host
	}
	return selectPartition(m, hosts, &meta.Topics[0])
}

func selectPartition(m *biz.Material, hosts map[int32]string, t *kmsg.MetadataResponseTopic) (broker, error) {
	d := &m.Config
	if t.Topic == nil || *t.Topic != d.Topic || t.IsInternal || t.ErrorCode != 0 || len(t.Partitions) == 0 {
		return broker{}, errFrame
	}
	index := int(binary.BigEndian.Uint32(m.PartitionKey[:])) % len(t.Partitions)
	partitions := make(map[int32]bool, len(t.Partitions))
	var leader broker
	for i := range t.Partitions {
		p := &t.Partitions[i]
		if partitions[p.Partition] || !acceptable(p, hosts, len(t.Partitions)) {
			return broker{}, errFrame
		}
		partitions[p.Partition] = true
		if int(p.Partition) == index {
			leader = broker{hosts[p.Leader], p.Partition}
		}
	}
	return leader, nil
}

func acceptable(p *kmsg.MetadataResponseTopicPartition, hosts map[int32]string, count int) bool {
	if p.ErrorCode != 0 || p.Partition < 0 || int(p.Partition) >= count || len(p.ISR) < 2 ||
		len(p.ISR) > len(hosts) || !slices.Contains(p.ISR, p.Leader) {
		return false
	}
	seen := make(map[int32]bool, len(p.ISR))
	for _, id := range p.ISR {
		if id < 0 || hosts[id] == "" || seen[id] {
			return false
		}
		seen[id] = true
	}
	return true
}

func recordBatch(m *biz.Material, producer *kmsg.InitProducerIDResponse) ([]byte, error) {
	record := kmsg.Record{Key: m.PartitionKey[:], Value: m.Payload, Headers: []kmsg.Header{
		{Key: "messageId", Value: []byte(m.ActionID)},
		{Key: "signature", Value: []byte(m.Signature)},
		{Key: "payloadDigest", Value: []byte(digest(m))},
	}}
	n := len(record.AppendTo(nil)) - 1
	if n < 0 || n > 128<<10 {
		return nil, errFrame
	}
	record.Length = int32(n)
	b := kmsg.RecordBatch{
		Magic: 2, PartitionLeaderEpoch: -1, FirstTimestamp: m.EventTime.UnixMilli(),
		MaxTimestamp: m.EventTime.UnixMilli(),
		ProducerID:   producer.ProducerID, ProducerEpoch: producer.ProducerEpoch, FirstSequence: 0, NumRecords: 1,
		Records: record.AppendTo(nil),
	}
	raw := b.AppendTo(nil)
	if len(raw) < 61 || len(raw) > maxFrame {
		return nil, errFrame
	}
	binary.BigEndian.PutUint32(raw[8:], uint32((len(raw)-12)&0x7fffffff))
	// Kafka 记录批次的 CRC32C 从 attributes 到尾部，CRC 字段本身不参与。
	binary.BigEndian.PutUint32(raw[17:], crc32.Checksum(raw[21:], crc32.MakeTable(crc32.Castagnoli)))
	return raw, nil
}

func (a *attempt) kafka(ctx context.Context) biz.Outcome {
	conn, err := a.secure(ctx, a.m.Config.Host)
	if err != nil {
		return a.failure(err)
	}
	defer func() { _ = conn.Close() }()
	a.pass(auth)
	return a.kafkaSession(ctx, newSession(conn))
}

func (a *attempt) kafkaSession(ctx context.Context, s *session) biz.Outcome {
	if a.m.Purpose == biz.ProbeOnly {
		if err := a.begin(ctx); err != nil {
			return a.failure(err)
		}
	}
	var meta kmsg.MetadataResponse
	req := &kmsg.MetadataRequest{
		Version: 8, AllowAutoTopicCreation: false,
		Topics: []kmsg.MetadataRequestTopic{{Topic: &a.m.Config.Topic}},
	}
	if err := kafkaRequest(s, 1, req, &meta); err != nil {
		return a.failure(err)
	}
	selected, err := selectBroker(a.m, &meta)
	if err != nil {
		return a.failure(err)
	}
	if a.m.Purpose == biz.ProbeOnly {
		return outcome(biz.Confirmed, "TOPIC_VISIBLE")
	}
	if selected.host != a.m.Config.Host {
		leader, err := a.secure(ctx, selected.host)
		if err != nil {
			return a.failure(err)
		}
		defer func() { _ = leader.Close() }()
		s = newSession(leader)
	}
	return a.produce(ctx, s, selected.partition)
}

func (a *attempt) produce(ctx context.Context, s *session, partition int32) biz.Outcome {
	if err := a.check(ctx); err != nil {
		return a.failure(err)
	}
	initReq := kmsg.NewInitProducerIDRequest()
	initReq.Version = 4
	var producer kmsg.InitProducerIDResponse
	if err := kafkaRequest(s, 2, &initReq, &producer); err != nil {
		return a.failure(err)
	}
	// InitProducerID 阶段未发 Produce。协调器初始化、选主或请求超时只触发调度等待。
	switch producer.ErrorCode {
	case 7, 13, 14, 15, 16:
		return biz.Outcome{Kind: biz.Retryable, Reason: "COORDINATOR_PENDING", Fault: true}
	}
	if producer.ErrorCode != 0 || producer.ProducerID < 0 || producer.ProducerEpoch < 0 {
		return outcome(biz.PolicyBlocked, "PRODUCER_UNAVAILABLE")
	}
	records, err := recordBatch(a.m, &producer)
	if err != nil {
		return outcome(biz.Rejected, "ENCODING")
	}
	topic := a.m.Config.Topic
	req := &kmsg.ProduceRequest{
		Version: 8, Acks: -1, TimeoutMillis: 3000,
		Topics: []kmsg.ProduceRequestTopic{{Topic: topic, Partitions: []kmsg.ProduceRequestTopicPartition{{
			Partition: partition, Records: records,
		}}}},
	}
	if err := a.begin(ctx); err != nil {
		return a.failure(err)
	}
	var result kmsg.ProduceResponse
	if err := kafkaRequest(s, 3, req, &result); err != nil {
		return a.failure(err)
	}
	return offsets(&result, topic, partition)
}

func offsets(v *kmsg.ProduceResponse, topic string, partition int32) biz.Outcome {
	unknown := outcome(biz.Ambiguous, "OFFSET_MISSING")
	if len(v.Topics) != 1 || v.Topics[0].Topic != topic || len(v.Topics[0].Partitions) != 1 {
		return unknown
	}
	p := &v.Topics[0].Partitions[0]
	if p.Partition != partition {
		return unknown
	}
	switch p.ErrorCode {
	case 0:
		if p.BaseOffset < 0 || len(p.ErrorRecords) > 0 {
			return unknown
		}
		return biz.Result(biz.Confirmed, "OFFSET_COMMITTED", v.AppendTo(nil))
	case 29, 31:
		return outcome(biz.PolicyBlocked, "PRODUCE_PERMISSION")
	case 10, 17:
		return outcome(biz.Rejected, "PRODUCE_REJECTED")
	case 19:
		return biz.Outcome{Kind: biz.Retryable, Reason: "REPLICAS_UNAVAILABLE", Fault: true}
	default:
		return unknown
	}
}
