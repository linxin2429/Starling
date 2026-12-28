package send

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/linxin2429/Starling/pkg/egress"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

func metadata(m *biz.Material) *kmsg.MetadataResponse {
	m.Config.Brokers = []string{"replica.example.org"}
	return &kmsg.MetadataResponse{Version: 8, Brokers: []kmsg.MetadataResponseBroker{
		{NodeID: 1, Host: m.Config.Host, Port: 9093}, {NodeID: 2, Host: m.Config.Brokers[0], Port: 9093},
	}, Topics: []kmsg.MetadataResponseTopic{{
		Topic: &m.Config.Topic, Partitions: []kmsg.MetadataResponseTopicPartition{{
			Partition: 0,
			Leader:    1, ISR: []int32{1, 2},
		}},
	}}}
}

func kafkaReply(id uint32, r kmsg.Response) []byte {
	head := binary.BigEndian.AppendUint32(nil, id)
	if r.IsFlexible() {
		head = append(head, 0)
	}
	b := r.AppendTo(head)
	return append(binary.BigEndian.AppendUint32(nil, uint32(len(b)&0x7fffffff)), b...)
}

func partitionReply(m *biz.Material, code int16) *kmsg.ProduceResponse {
	return &kmsg.ProduceResponse{Version: 8, Topics: []kmsg.ProduceResponseTopic{{
		Topic: m.Config.Topic, Partitions: []kmsg.ProduceResponseTopicPartition{{
			Partition: 0, ErrorCode: code, BaseOffset: 30,
		}},
	}}}
}

func TestKafkaApprovedTopology(t *testing.T) {
	a := testAttempt(biz.Kafka, biz.ProbeOnly)
	m := a.m
	meta := metadata(m)
	selected, err := selectBroker(m, meta)
	require.NoError(t, err)
	require.Equal(t, m.Config.Host, selected.host)
	s, b := script(kafkaReply(1, meta))
	require.Equal(t, biz.Confirmed, a.kafkaSession(t.Context(), s).Kind)
	require.Contains(t, b.String(), m.Config.Topic)
	meta.Brokers[1].Host = "other.example.org"
	_, err = selectBroker(m, meta)
	require.ErrorIs(t, err, egress.ErrBlocked)
	meta = metadata(m)
	meta.Brokers[0].Port = 9092
	_, err = selectBroker(m, meta)
	require.ErrorIs(t, err, egress.ErrBlocked)
	meta = metadata(m)
	meta.Topics[0].IsInternal = true
	_, err = selectBroker(m, meta)
	require.ErrorIs(t, err, errFrame)
	for _, isr := range [][]int32{{1}, {1, 1}, {1, 3}, {0, 2}, {-1, 1}} {
		meta = metadata(m)
		meta.Topics[0].Partitions[0].ISR = isr
		_, err = selectBroker(m, meta)
		require.ErrorIs(t, err, errFrame)
	}
	_, err = selectBroker(m, &kmsg.MetadataResponse{})
	require.ErrorIs(t, err, egress.ErrBlocked)
}

func TestKafkaBatch(t *testing.T) {
	m := testAttempt(biz.Kafka, biz.Send).m
	producer := &kmsg.InitProducerIDResponse{Version: 4, ProducerID: 81, ProducerEpoch: 3}
	raw, err := recordBatch(m, producer)
	require.NoError(t, err)
	require.Equal(t, len(raw)-12, int(binary.BigEndian.Uint32(raw[8:])))
	require.Equal(t, binary.BigEndian.Uint32(raw[17:]), crc32.Checksum(raw[21:], crc32.MakeTable(crc32.Castagnoli)))
	var batch kmsg.RecordBatch
	require.NoError(t, batch.ReadFrom(raw))
	require.Equal(t, int64(81), batch.ProducerID)
	require.Equal(t, int16(3), batch.ProducerEpoch)
	require.Equal(t, int32(1), batch.NumRecords)
	var record kmsg.Record
	require.NoError(t, record.ReadFrom(batch.Records))
	require.Equal(t, m.PartitionKey[:], record.Key)
	require.Equal(t, m.Payload, record.Value)
	require.Len(t, record.Headers, 3)
	value, n := binary.Varint(batch.Records)
	require.Equal(t, int64(len(batch.Records)-n), value)
	m.Payload = make([]byte, 200<<10)
	_, err = recordBatch(m, producer)
	require.ErrorIs(t, err, errFrame)
}

func TestKafkaInitProducer(t *testing.T) {
	for _, code := range []int16{7, 13, 14, 15, 16, 31} {
		a := testAttempt(biz.Kafka, biz.Send)
		initResp := &kmsg.InitProducerIDResponse{Version: 4, ErrorCode: code, ProducerID: -1, ProducerEpoch: -1}
		s, wire := script(kafkaReply(2, initResp))
		out := a.produce(t.Context(), s, 0)
		if code == 31 {
			require.Equal(t, biz.PolicyBlocked, out.Kind)
		} else {
			require.Equal(t, biz.Retryable, out.Kind)
			require.Equal(t, "COORDINATOR_PENDING", out.Reason)
		}
		require.False(t, a.started.Load())
		require.NotContains(t, wire.String(), a.m.Signature)
	}
}

func TestKafkaProducerEvidence(t *testing.T) {
	for _, tc := range []struct {
		code    int16
		outcome string
	}{
		{0, biz.Confirmed}, {29, biz.PolicyBlocked}, {10, biz.Rejected}, {19, biz.Retryable}, {20, biz.Ambiguous},
	} {
		a := testAttempt(biz.Kafka, biz.Send)
		initResp := &kmsg.InitProducerIDResponse{Version: 4, ProducerID: 81, ProducerEpoch: 3}
		s, w := script(kafkaReply(1, metadata(a.m)), kafkaReply(2, initResp),
			kafkaReply(3, partitionReply(a.m, tc.code)))
		out := a.kafkaSession(t.Context(), s)
		require.Equal(t, tc.outcome, out.Kind)
		require.True(t, a.started.Load())
		raw := w.Bytes()
		for range 2 {
			raw = raw[4+int(binary.BigEndian.Uint32(raw)):]
		}
		require.Equal(t, uint16(0), binary.BigEndian.Uint16(raw[4:]))
		clientLen := int(binary.BigEndian.Uint16(raw[12:]))
		var req kmsg.ProduceRequest
		req.Version = 8
		require.NoError(t, req.ReadFrom(raw[14+clientLen:]))
		require.Equal(t, int16(-1), req.Acks)
		require.Len(t, req.Topics, 1)
		require.True(t, bytes.Contains(raw, []byte(a.m.Signature)))
	}
	a := testAttempt(biz.Kafka, biz.Send)
	v := partitionReply(a.m, 0)
	require.Equal(t, biz.Ambiguous, offsets(v, "other", 0).Kind)
	require.Equal(t, biz.Ambiguous, offsets(v, a.m.Config.Topic, 1).Kind)
	v.Topics[0].Partitions[0].BaseOffset = -1
	require.Equal(t, biz.Ambiguous, offsets(v, a.m.Config.Topic, 0).Kind)
	wrong := &kmsg.InitProducerIDResponse{Version: 4, ProducerID: -1}
	s, _ := script(kafkaReply(2, wrong))
	require.Equal(t, biz.PolicyBlocked, a.produce(t.Context(), s, 0).Kind)
	s, _ = script(kafkaReply(5, wrong))
	require.Equal(t, biz.Retryable, a.produce(t.Context(), s, 0).Kind)
	s, _ = script(nil)
	require.Equal(t, biz.Retryable, a.kafkaSession(t.Context(), s).Kind)
}
