//go:build integration

package data

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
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
	benchmarkIngest(b, 1, 1)
}

// BenchmarkProcessorPartitionsR3 同时向全部分区施压，所有批次共享同一进程的在途额度。
func BenchmarkProcessorPartitionsR3(b *testing.B) {
	benchmarkIngest(b, mq.DefaultPartitions, 1)
}

// 每轮共 40960 条，分区内两个消费者各自完成即续发，不等待其他分区。
func BenchmarkProcessorContinuousR3(b *testing.B) {
	for _, active := range []int{8, 16, 32} {
		b.Run(strconv.Itoa(active), func(b *testing.B) { benchmarkIngest(b, active, 320/active) })
	}
}

type timedStore struct {
	*measuredStore
	query, write, verification atomic.Int64
}

func (s *timedStore) Lookup(ctx context.Context, g ingest.Guard, seq int64, phase string,
	hold ...func(int) error,
) (ingest.Plan, bool, error) {
	start := time.Now()
	p, ok, err := s.measuredStore.Lookup(ctx, g, seq, phase, hold...)
	s.query.Add(int64(time.Since(start)))
	return p, ok, err
}

func (s *timedStore) Select(ctx context.Context, g ingest.Guard, seq int64, phase string,
	data []byte, hold ...func(int) error,
) (ingest.Plan, error) {
	start := time.Now()
	p, err := s.planStore.Select(ctx, g, seq, phase, data, hold...)
	s.write.Add(int64(time.Since(start)))
	return p, err
}

func (s *timedStore) Verify(ctx context.Context, g ingest.Guard, slot int, plans []ingest.Plan) error {
	start := time.Now()
	err := s.planStore.Verify(ctx, g, slot, plans)
	s.verification.Add(int64(time.Since(start)))
	return err
}

func benchmarkIngest(b *testing.B, active, rounds int) {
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
	store := &timedStore{measuredStore: &measuredStore{planStore: i.store}}
	i.store = store
	for p := range i.parts {
		i.parts[p].verify.store = store
	}
	product := benchmarkProduct(b)
	const width = 64
	batches := make([][width]biz.Envelope, 2*active)
	ports := &benchmarkPorts{fuzzPorts: fuzzPorts{product: product}, repliesByDevice: make(map[[16]byte]*atomic.Int64)}
	pipe := biz.NewPipeline(biz.Dependencies{
		Clock: h.clock, Products: ports, Window: ports, Metrics: h.metrics,
		Ingest: i, Publisher: h.pub, Notify: ports,
	}, 2, 32)
	failures := make([]error, len(batches))
	next := make([]atomic.Int64, active)
	for k := range batches {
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
			e.NumDelivered = 1
			ports.repliesByDevice[e.DeviceID] = new(atomic.Int64)
			batches[k][j] = e
		}
	}
	var perPartition int64
	expected := make([][]benchmarkIdentity, active)
	var durations []time.Duration
	tech := i.identity.conn[1].NATS()
	start := tech.Stats()
	b.ReportAllocs()
	for b.Loop() {
		for p := range expected {
			expected[p] = append(expected[p], make([]benchmarkIdentity, 2*width*rounds)...)
		}
		baseTime := len(durations)
		durations = append(durations, make([]time.Duration, len(batches)*rounds)...)
		var wg sync.WaitGroup
		for k := range batches {
			wg.Go(func() {
				for round := range rounds {
					base := next[k%active].Add(width) - width
					t0 := time.Now()
					err := runBenchmarkBatch(ctx, pipe, ports, batches[k][:], base, expected[k%active][base:base+width])
					durations[baseTime+k*rounds+round] = time.Since(t0)
					if err != nil {
						failures[k] = err
						return
					}
				}
			})
		}
		wg.Wait()
		perPartition += int64(2 * width * rounds)
		for _, err := range failures {
			require.NoError(b, err)
		}
	}
	n := perPartition * int64(active)
	slices.Sort(durations)
	b.ReportMetric(float64(durations[(99*len(durations)-1)/100])/1e6, "ms/batch-p99")
	b.ReportMetric(float64(n)/b.Elapsed().Seconds(), "msg/s")
	reportBenchmarkIO(b, i.metrics, n)
	b.ReportMetric(float64(tech.Stats().OutMsgs-start.OutMsgs)/float64(n), "tech/msg")
	var reads int64
	for part, c := range interests {
		reads += store.reads[part].Load()
		mqtest.WaitPending(b, c, uint64(perPartition))
	}
	b.ReportMetric(float64(reads)/float64(n), "guard/msg")
	require.Equal(b, n, store.heads.Load()+int64(testutil.ToFloat64(i.metrics.planFresh)))
	b.ReportMetric(float64(store.heads.Load())/float64(n), "lookup/msg")
	b.ReportMetric(float64(store.query.Load())/float64(n)/1e3, "µs-lookup/msg")
	b.ReportMetric(float64(store.write.Load())/float64(n)/1e3, "µs-select/msg")
	control, err := conn.JetStream().Stream(ctx, h.baseline.GuardStream.Name)
	require.NoError(b, err)
	checked := int64(control.CachedInfo().State.LastSeq) - h.baseline.GuardStream.LastSeq
	require.Positive(b, checked)
	b.ReportMetric(float64(store.verification.Load())/float64(checked)/1e3, "µs-verify/batch")
	b.ReportMetric(float64(n)/float64(checked), "msg/verify")
	receipts, err := conn.JetStream().Stream(ctx, h.baseline.Receipts.Name)
	require.NoError(b, err)
	const proofWidth = width / 2
	require.EqualValues(b, n/proofWidth, receipts.CachedInfo().State.LastSeq)
	b.ReportMetric(float64(receipts.CachedInfo().State.Bytes)/float64(n), "receipt-B/msg")
	var planBytes uint64
	events := make([][]int64, active)
	for p, interest := range interests {
		stream, err := conn.JetStream().Stream(ctx, h.baseline.Plans[p].Name)
		require.NoError(b, err)
		require.EqualValues(b, perPartition, stream.CachedInfo().State.LastSeq)
		planBytes += stream.CachedInfo().State.Bytes
		events[p] = checkBenchmarkOutput(b, interest, h, p, expected[p])
	}
	checkBenchmarkReceipts(b, conn, h, events, n/proofWidth, proofWidth)
	b.ReportMetric(float64(planBytes)/float64(n), "plan-B/msg")
}

type benchmarkPorts struct {
	fuzzPorts
	repliesByDevice map[[16]byte]*atomic.Int64
}

func (p *benchmarkPorts) Reply(_ context.Context, reply biz.Reply) {
	p.repliesByDevice[reply.DeviceID].Add(1)
}

func reportBenchmarkIO(b *testing.B, m *Metrics, total int64) {
	b.Helper()
	reg := prometheus.NewRegistry()
	require.NoError(b, reg.Register(m.ioDuration))
	families, err := reg.Gather()
	require.NoError(b, err)
	for _, f := range families {
		for _, sample := range f.Metric {
			h := sample.GetHistogram()
			op, stage := sample.Label[0].GetValue(), sample.Label[1].GetValue()
			count := h.GetSampleCount()
			if count == 0 {
				continue
			}
			if op == "write" && stage == "request" {
				require.EqualValues(b, total, int64(testutil.ToFloat64(m.ioItems.WithLabelValues("write"))))
				b.ReportMetric(float64(total)/float64(count), "msg/commit")
			}
			b.ReportMetric(h.GetSampleSum()*1e6/float64(count), "µs-"+op+"-"+stage)
		}
	}
}

type benchmarkIdentity struct {
	device, mid uuid.UUID
}

func runBenchmarkBatch(ctx context.Context, pipe *biz.Pipeline, ports *benchmarkPorts, batch []biz.Envelope,
	base int64, expected []benchmarkIdentity,
) error {
	now := pipe.Clock.Now().Truncate(time.Millisecond)
	for j := range batch {
		n := base + int64(j+1)
		e := &batch[j]
		e.MID, e.ReceiveTime = idgen.New(), now
		expected[j] = benchmarkIdentity{e.DeviceID, e.MID}
		seq := strconv.FormatInt(n, 10)
		e.Payload = []byte(`{"id":"` + seq + `","params":{"temperature":26,"seq":` + seq + `}}`)
		e.Bytes = e.Payload
		e.Delivery.Sequence, e.Delivery.PhysicalSequence = n, n
	}
	results := pipe.HandleBatch(ctx, batch)
	if len(results) != len(batch) {
		return fmt.Errorf("返回 %d 项，预期 %d 项", len(results), len(batch))
	}
	for j, result := range results {
		if result.Err != nil || result.Label != "ok" {
			return fmt.Errorf("分区 %d 序号 %d 处理失败: %+v", batch[j].Delivery.Partition, batch[j].Delivery.Sequence, result)
		}
	}
	for j := range batch {
		if n := ports.repliesByDevice[batch[j].DeviceID].Swap(0); n != 1 {
			return fmt.Errorf("序号 %d 得到 %d 条应答，预期 1 条", batch[j].Delivery.Sequence, n)
		}
	}
	return nil
}

// 计时结束后按实际来源位置核对，不假设两批按输入先后写入。
func checkBenchmarkOutput(b *testing.B, interest jetstream.Consumer, h *ingestFixture,
	part int, expected []benchmarkIdentity,
) []int64 {
	b.Helper()
	n := int64(len(expected))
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
		require.Equal(b, expected[seq-1].device.String(), event.GetDeviceId())
		require.Equal(b, expected[seq-1].mid.String(), event.GetMid())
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
