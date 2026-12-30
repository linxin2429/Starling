//go:build integration

package data

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

func benchmarkProduct(b *testing.B) biz.Product {
	b.Helper()
	value := tsl.DataType{Type: tsl.TypeInt, Int: &tsl.IntSpecs{Min: new(int64(0)), Max: new(int64(100000000))}}
	validator, err := tsl.Compile(&tsl.Model{Properties: []tsl.Property{
		{Identifier: "temperature", Name: "温度", AccessMode: tsl.ReadOnly, DataType: value},
		{Identifier: "seq", Name: "序号", AccessMode: tsl.ReadOnly, DataType: value},
	}})
	require.NoError(b, err)
	return biz.Product{Config: biz.ProductConfig{
		TenantID: idgen.New(), ProductID: idgen.New(), ModelVersion: 1, Revision: 1,
	}, Model: biz.Model{Validator: validator}}
}

// BenchmarkProcessorR3 从已解码的普通属性上报计至凭证确认。产品、去重和通知
// 用本地端口，计划、校验、EVENTS 和凭证使用真实三副本。每轮两批同分区并发。
func BenchmarkProcessorR3(b *testing.B) {
	benchmarkIngest(b, 1)
}

// BenchmarkProcessorPartitionsR3 同时向全部分区施压，所有批次共享同一进程的在途额度。
func BenchmarkProcessorPartitionsR3(b *testing.B) {
	benchmarkIngest(b, mq.DefaultPartitions)
}

func benchmarkIngest(b *testing.B, active int) {
	urls := mqtest.StartNATSCluster(b)
	h := partitionFixture(b, max(2, active))
	conn := clusterConn(b, urls[0], mq.DefaultAsyncMaxPending)
	h.pub.pub = mq.NewPublisher(conn, mq.PublisherOptions{Service: "processor"})
	b.Cleanup(func() { require.NoError(b, h.pub.Drain(context.WithoutCancel(b.Context()))) })
	interests := make([]jetstream.Consumer, active)
	interests[0] = readyCluster(b, conn, h, 3)
	ctx := b.Context()
	for p := range active {
		for _, name := range []string{h.baseline.Plans[p].Name, h.baseline.Events[p].Name} {
			stream, err := conn.JetStream().Stream(ctx, name)
			require.NoError(b, err)
			cfg := stream.CachedInfo().Config
			cfg.MaxBytes = 512 << 20
			_, err = conn.JetStream().UpdateStream(ctx, cfg)
			require.NoError(b, err)
		}
		if p > 0 {
			c, err := conn.JetStream().CreateOrUpdateConsumer(ctx, h.baseline.Events[p].Name, jetstream.ConsumerConfig{
				Durable: "proof-event-reader", AckPolicy: jetstream.AckExplicitPolicy,
			})
			require.NoError(b, err)
			interests[p] = c
		}
	}
	i := h.processorAt(b, conn, urls[0], 0)
	store := &measuredStore{planStore: i.store}
	i.store = store
	product := benchmarkProduct(b)
	const width = 64
	batches := make([][width]biz.Envelope, 2*active)
	pipes := make([]*biz.Pipeline, len(batches))
	ports := make([]*fuzzPorts, len(batches))
	results := make([][]biz.Result, len(batches))
	for k := range batches {
		ports[k] = &fuzzPorts{product: product}
		pipes[k] = biz.NewPipeline(biz.Dependencies{
			Clock: h.clock, Products: ports[k], Window: ports[k], Metrics: h.metrics,
			Ingest: i, Publisher: h.pub, Notify: ports[k],
		}, 2, 32)
		for j := range batches[k] {
			e := h.e
			e.TenantID, e.ProductID = product.Config.TenantID, product.Config.ProductID
			e.DeviceID = idgen.New()
			for mq.Partition(e.DeviceID, h.cfg.Partitions) != k%active {
				e.DeviceID = idgen.New()
			}
			e.ProductKey, e.DeviceName = "Product1", "meter"+strconv.Itoa(k*width+j)
			e.Topic = "/sys/Product1/" + e.DeviceName + "/thing/property/post"
			e.Delivery = new(*h.e.Delivery)
			e.Delivery.Partition = k % active
			batches[k][j] = e
		}
	}
	var perPartition int64
	tech := i.identity.conn[1].NATS()
	start := tech.Stats()
	b.ReportAllocs()
	for b.Loop() {
		now := h.clock.Now().Truncate(time.Millisecond)
		var wg sync.WaitGroup
		for k := range batches {
			wg.Go(func() {
				ports[k].replies = ports[k].replies[:0]
				for j := range batches[k] {
					n := perPartition + int64((k/active)*width+j+1)
					e := &batches[k][j]
					e.MID, e.ReceiveTime = idgen.New(), now
					seq := strconv.FormatInt(n, 10)
					e.Payload = []byte(`{"id":"` + seq + `","params":{"temperature":26,"seq":` + seq + `}}`)
					e.Bytes = e.Payload
					e.Delivery.Sequence, e.Delivery.PhysicalSequence = n, n
				}
				results[k] = pipes[k].HandleBatch(ctx, batches[k][:])
			})
		}
		wg.Wait()
		perPartition += 2 * width
		for k, batch := range results {
			require.Len(b, batch, width)
			for j, result := range batch {
				if result.Err != nil || result.Label != "ok" {
					b.Fatalf("分区 %d 序号 %d 处理失败: %+v", k%active, batches[k][j].Delivery.Sequence, result)
				}
			}
			require.Len(b, ports[k].replies, width)
		}
	}
	n := perPartition * int64(active)
	b.ReportMetric(float64(n)/b.Elapsed().Seconds(), "msg/s")
	b.ReportMetric(float64(tech.Stats().OutMsgs-start.OutMsgs)/float64(n), "tech/msg")
	var reads int64
	for part, c := range interests {
		reads += store.reads[part].Load()
		mqtest.WaitPending(b, c, uint64(perPartition))
	}
	b.ReportMetric(float64(reads)/float64(n), "guard/msg")
	require.Equal(b, n, store.heads.Load())
	control, err := conn.JetStream().Stream(ctx, h.baseline.GuardStream.Name)
	require.NoError(b, err)
	checked := int64(control.CachedInfo().State.LastSeq) - h.baseline.GuardStream.LastSeq
	require.Positive(b, checked)
	b.ReportMetric(float64(n)/float64(checked), "msg/verify")
	receipts, err := conn.JetStream().Stream(ctx, h.baseline.Receipts.Name)
	require.NoError(b, err)
	require.EqualValues(b, n/width, receipts.CachedInfo().State.LastSeq)
	events := make([][]int64, active)
	for p, interest := range interests {
		stream, err := conn.JetStream().Stream(ctx, h.baseline.Plans[p].Name)
		require.NoError(b, err)
		require.EqualValues(b, perPartition, stream.CachedInfo().State.LastSeq)
		events[p] = checkBenchmarkOutput(b, interest, h, p, perPartition)
	}
	checkBenchmarkReceipts(b, conn, h, events, n/width, width)
}

// 计时结束后按实际来源位置核对，不假设两批按输入先后写入。
func checkBenchmarkOutput(b *testing.B, interest jetstream.Consumer, h *ingestFixture, part int, n int64) []int64 {
	b.Helper()
	events := make([]int64, n+1)
	readBenchmarkMessages(b, interest, n, func(m jetstream.Msg) {
		var event eventv1.DeviceEvent
		require.NoError(b, proto.Unmarshal(m.Data(), &event))
		p := event.GetProperty()
		require.Equal(b, h.cfg.Epoch, p.GetSourceEpoch())
		require.NotNil(b, p.SourcePartition)
		require.EqualValues(b, part, p.GetSourcePartition())
		seq := p.GetSourceSeq()
		require.Positive(b, seq)
		require.LessOrEqual(b, seq, n)
		require.Zero(b, events[seq])
		meta, err := m.Metadata()
		require.NoError(b, err)
		events[seq] = int64(meta.Sequence.Stream)
		require.Len(b, p.Points, 2)
		values := make(map[string]int64, 2)
		for _, point := range p.Points {
			require.True(b, point.GetRuleEligible())
			values[point.PropertyId] = point.GetValue().GetIntValue()
		}
		require.Equal(b, int64(26), values["temperature"])
		require.Equal(b, seq, values["seq"])
	})
	return events
}

func checkBenchmarkReceipts(b *testing.B, conn *mq.Conn, h *ingestFixture, all [][]int64, count int64, width int) {
	b.Helper()
	ctx, cancel := context.WithTimeout(b.Context(), 30*time.Second)
	defer cancel()
	receipts, err := conn.JetStream().CreateOrUpdateConsumer(ctx, h.baseline.Receipts.Name,
		jetstream.ConsumerConfig{Durable: "proof-receipt-reader", AckPolicy: jetstream.AckExplicitPolicy})
	require.NoError(b, err)
	mqtest.WaitPending(b, receipts, uint64(count))
	readBenchmarkMessages(b, receipts, count, func(m jetstream.Msg) {
		batch, err := h.cfg.Decode(&mq.Message{Subject: m.Subject(), Header: m.Headers(), Data: m.Data()})
		require.NoError(b, err)
		part := int(batch.GetSourcePartition())
		require.Less(b, part, len(all))
		events := all[part]
		require.Equal(b, mq.IngestReceiptSubject(part), m.Subject())
		require.Len(b, batch.SourceSequences, width)
		var last int64
		for _, seq := range batch.SourceSequences {
			require.Positive(b, seq)
			require.Less(b, seq, int64(len(events)))
			require.Positive(b, events[seq])
			last = max(last, events[seq])
			events[seq] = 0
		}
		expected := make([]int64, h.cfg.Partitions)
		expected[part] = last
		require.Equal(b, expected, batch.MaxEventSeq)
	})
}

func readBenchmarkMessages(b *testing.B, c jetstream.Consumer, n int64, check func(jetstream.Msg)) {
	b.Helper()
	for n > 0 {
		count := min(n, 256)
		batch, err := c.Fetch(int(count), jetstream.FetchMaxWait(5*time.Second))
		require.NoError(b, err)
		var received int64
		for m := range batch.Messages() {
			check(m)
			require.NoError(b, m.Ack())
			received++
		}
		require.NoError(b, batch.Error())
		require.Equal(b, count, received)
		n -= received
	}
}
