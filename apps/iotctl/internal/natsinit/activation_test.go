package natsinit_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/iotctl/internal/natsinit"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
)

const (
	epochID    = "0190f3c2-7a4b-7c3d-8e5f-0123456789aa"
	sinkTenant = "0190f3c2-7a4b-7c3d-8e5f-0123456789ab"
)

func activationPlan(t *testing.T) natsinit.Plan {
	t.Helper()
	p := testPlan()
	p.BudgetBytes = 20 << 30
	p.P3 = natsinit.DefaultP3Plan()
	p.P3.SourceEpoch = epochID
	p.P3.BaselinePath = filepath.Join(t.TempDir(), "evidence", "baseline.json")
	p.P3.SinkGroups = "default=" + sinkTenant
	return p
}

func TestGuardCapacity(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		partitions int
		guardBytes int64
	}{
		{"开发部署", 8, 16 << 20},
		{"保留固定下限", 63, 16 << 20},
		{"超出下限", 64, 64 * 65 * 2048 * 2},
		{"最大分区", 1024, 1024 * 65 * 2048 * 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := activationPlan(t)
			p.Partitions, p.BudgetBytes = tc.partitions, 0
			var guard int64
			for _, stream := range natsinit.Streams(3, p) {
				p.BudgetBytes += stream.MaxBytes
				if stream.Name == mq.StreamProcGuard {
					guard = stream.MaxBytes
				}
			}
			require.Equal(t, tc.guardBytes, guard)
			require.NoError(t, p.Validate())
			p.BudgetBytes--
			require.ErrorContains(t, p.Validate(), "stream_budget_bytes")
		})
	}
}

func TestP3Activation(t *testing.T) {
	t.Parallel()
	p := activationPlan(t)
	ctx := t.Context()
	js := newJetStream(t)
	require.NoError(t, p.Validate())
	_, err := natsinit.Init(ctx, js, 1, p)
	require.NoError(t, err)
	first, err := os.ReadFile(p.P3.BaselinePath)
	require.NoError(t, err)
	b, err := ingest.ReadBaseline(p.P3.BaselinePath)
	require.NoError(t, err)
	require.Equal(t, epochID, b.Epoch)
	require.Equal(t, int64(1), b.Guards[0].GuardSeq)
	require.Equal(t, int64(2), b.Guards[1].GuardSeq)
	require.NoFileExists(t, p.P3.BaselinePath+".pending")
	// 即使 processor 在订阅者上线前发布 RAW，两份兴趣也都已经建立。
	_, err = js.Publish(ctx, "iot.evt.1.raw.t.p", []byte("raw"))
	require.NoError(t, err)
	for _, durable := range []string{"rule-eval", "data-writer-tdengine"} {
		c, err := js.Consumer(ctx, b.Events[1].Name, durable)
		require.NoError(t, err)
		require.Equal(t, uint64(1), c.CachedInfo().NumPending)
	}
	// 首次属性必须保留到最新值写者上线，不能靠历史写者代替确认。
	_, err = js.Publish(ctx, "iot.evt.1.prop.t.p", []byte("prop"))
	require.NoError(t, err)
	latest, err := js.Consumer(ctx, b.Events[1].Name, "data-writer-latest")
	require.NoError(t, err)
	require.Equal(t, uint64(1), latest.CachedInfo().NumPending)
	_, err = natsinit.Init(ctx, js, 1, p)
	require.NoError(t, err)
	results, err := natsinit.Status(ctx, js, p)
	require.NoError(t, err)
	require.Len(t, results, 21)
	second, err := os.ReadFile(p.P3.BaselinePath)
	require.NoError(t, err)
	require.Equal(t, first, second)
	// 订阅丢失后同名重建会掩盖 Interest 缺口，status 和重跑均须失败。
	require.NoError(t, js.DeleteConsumer(ctx, b.Events[0].Name, "rule-eval"))
	_, err = natsinit.Status(ctx, js, p)
	require.ErrorIs(t, err, jetstream.ErrConsumerNotFound)
	_, err = natsinit.Init(ctx, js, 1, p)
	require.ErrorIs(t, err, jetstream.ErrConsumerNotFound)
}

func TestP3ExpandWriter(t *testing.T) {
	t.Parallel()
	p := activationPlan(t)
	ctx := t.Context()
	js := newJetStream(t)
	_, err := natsinit.Init(ctx, js, 1, testPlan())
	require.NoError(t, err)
	stream := mq.EventsStreamNames(2)[0]
	c, err := js.CreateConsumer(ctx, stream, jetstream.ConsumerConfig{
		Durable: "data-writer-tdengine", AckPolicy: jetstream.AckExplicitPolicy, MaxAckPending: 6512,
		AckWait: 60 * time.Second, MaxDeliver: 8,
		FilterSubjects: []string{"iot.evt.*.status.>", "iot.evt.*.event.>", "iot.evt.*.prop.>"},
	})
	require.NoError(t, err)
	created := c.CachedInfo().Created
	_, err = js.Publish(ctx, "iot.evt.0.event.t.p", []byte("before"))
	require.NoError(t, err)
	_, err = natsinit.Init(ctx, js, 1, p)
	require.ErrorContains(t, err, "未排空")
	require.NoFileExists(t, p.P3.BaselinePath)
	msg, err := c.Next(jetstream.FetchMaxWait(time.Second))
	require.NoError(t, err)
	require.NoError(t, msg.DoubleAck(ctx))
	_, err = natsinit.Init(ctx, js, 1, p)
	require.NoError(t, err)
	info, err := c.Info(ctx)
	require.NoError(t, err)
	require.Equal(t, created, info.Created)
	require.Equal(t, uint64(1), info.AckFloor.Stream)
	require.Equal(t, []string{"iot.evt.*.>"}, info.Config.FilterSubjects)
	b, err := ingest.ReadBaseline(p.P3.BaselinePath)
	require.NoError(t, err)
	require.Equal(t, int64(1), b.Events[0].LastSeq)
}

func TestP3PreserveLatestWriter(t *testing.T) {
	t.Parallel()
	p := activationPlan(t)
	ctx := t.Context()
	js := newJetStream(t)
	_, err := natsinit.Init(ctx, js, 1, testPlan())
	require.NoError(t, err)
	const stream, durable = "EVENTS_0", "data-writer-latest"
	writer, err := js.CreateConsumer(ctx, stream, jetstream.ConsumerConfig{
		Durable: durable, AckPolicy: jetstream.AckExplicitPolicy, MaxAckPending: 2560,
		AckWait: 30 * time.Second, MaxDeliver: 8, FilterSubject: "iot.evt.*.prop.>",
	})
	require.NoError(t, err)
	created := writer.CachedInfo().Created
	_, err = js.Publish(ctx, "iot.evt.0.prop.t.p", []byte("before"))
	require.NoError(t, err)
	msg, err := writer.Next(jetstream.FetchMaxWait(time.Second))
	require.NoError(t, err)
	require.NoError(t, msg.DoubleAck(ctx))
	_, err = natsinit.Init(ctx, js, 1, p)
	require.NoError(t, err)
	info, err := writer.Info(ctx)
	require.NoError(t, err)
	require.Equal(t, created, info.Created)
	require.Equal(t, uint64(1), info.AckFloor.Stream)

	// 即使配置完全相同，重建也可能已经丢失属性的兴趣和确认位置。
	require.NoError(t, js.DeleteConsumer(ctx, stream, durable))
	_, err = js.CreateConsumer(ctx, stream, info.Config)
	require.NoError(t, err)
	_, err = natsinit.Status(ctx, js, p)
	require.ErrorContains(t, err, "已重建")
	_, err = natsinit.Init(ctx, js, 1, p)
	require.ErrorContains(t, err, "已重建")
}

func TestP3PlanRejectsPartialConfiguration(t *testing.T) {
	t.Parallel()
	valid := activationPlan(t)
	for _, tc := range []struct {
		name   string
		change func(p *natsinit.Plan)
	}{
		{"缺代", func(p *natsinit.Plan) { p.P3.SourceEpoch = "" }},
		{"非规范代", func(p *natsinit.Plan) { p.P3.SourceEpoch = "bad" }},
		{"缺文件", func(p *natsinit.Plan) { p.P3.BaselinePath = "" }},
		{"错误块长", func(p *natsinit.Plan) { p.P3.BlockSize = 0 }},
		{"未分配容量", func(p *natsinit.Plan) { p.P3.RuleExecMaxBytes = 0 }},
		{"超额", func(p *natsinit.Plan) { p.BudgetBytes = 128 << 20 }},
		{"通配", func(p *natsinit.Plan) { p.P3.SinkGroups = "default=>" }},
		{"组保留字", func(p *natsinit.Plan) { p.P3.SinkGroups = "app=" + sinkTenant }},
		{"空租户", func(p *natsinit.Plan) { p.P3.SinkGroups = "one=" }},
		{"组重复", func(p *natsinit.Plan) { p.P3.SinkGroups += ";default=" + epochID }},
		{"跨组重复", func(p *natsinit.Plan) { p.P3.SinkGroups += ";more=" + sinkTenant }},
	} {
		t.Run(tc.name, func(t *testing.T) { p := valid; tc.change(&p); require.Error(t, p.Validate()) })
	}
	valid.P3.SinkGroups += ";another=" + epochID
	require.NoError(t, valid.Validate())
}

func TestP3BaselineDoesNotFollowReplacement(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	p := activationPlan(t)
	js := newJetStream(t)
	_, err := natsinit.Init(ctx, js, 1, p)
	require.NoError(t, err)
	b, err := ingest.ReadBaseline(p.P3.BaselinePath)
	require.NoError(t, err)
	wrong := p
	wrong.P3.BlockSize *= 2
	_, err = natsinit.Init(ctx, js, 1, wrong)
	require.ErrorContains(t, err, "来源代")
	require.NoError(t, js.DeleteStream(ctx, b.Receipts.Name))
	_, err = natsinit.Init(ctx, js, 1, p)
	require.ErrorIs(t, err, jetstream.ErrStreamNotFound)
	// 新的同名空流不能冒充原来的空流，哪怕所有序号仍为零。
	require.NoError(t, mq.EnsureStreams(ctx, js, mq.IngestReceiptsStream(
		mq.StreamOptions{MaxBytes: p.P3.IngestReceiptsMaxBytes})))
	_, err = natsinit.Init(ctx, js, 1, p)
	require.ErrorContains(t, err, "物理流已替换")
	require.NoError(t, os.Remove(p.P3.BaselinePath))
	_, err = natsinit.Init(ctx, js, 1, p)
	require.ErrorContains(t, err, "未排空")
	require.NoFileExists(t, p.P3.BaselinePath)
}

func TestP3InterruptedBootstrap(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	p := activationPlan(t)
	js := newJetStream(t)
	_, err := natsinit.Init(ctx, js, 1, testPlan())
	require.NoError(t, err)
	// 中途发现已存在的拓扑与部署约定不同，不能擅自改写它。
	name := mq.EventsStreamNames(p.Partitions)[0]
	_, err = js.CreateConsumer(ctx, name, jetstream.ConsumerConfig{
		Durable:   "rule-eval",
		AckPolicy: jetstream.AckExplicitPolicy, FilterSubject: "iot.evt.*.raw.>", MaxDeliver: 2,
	})
	require.NoError(t, err)
	_, err = natsinit.Init(ctx, js, 1, p)
	require.ErrorContains(t, err, "参数不符")
	path := p.P3.BaselinePath
	require.NoFileExists(t, path)
	original, err := os.ReadFile(path + ".pending")
	require.NoError(t, err)
	require.NoError(t, js.DeleteConsumer(ctx, name, "rule-eval"))
	require.NoError(t, os.WriteFile(path+".pending", []byte("{}"), 0o600))
	resized := p
	resized.DomainMaxBytes++
	_, err = natsinit.Init(ctx, js, 1, resized)
	require.ErrorContains(t, err, "暂存")
	unchanged, err := js.Stream(ctx, mq.StreamDomain)
	require.NoError(t, err)
	require.Equal(t, p.DomainMaxBytes, unchanged.CachedInfo().Config.MaxBytes)
	require.NoError(t, os.WriteFile(path+".pending", original, 0o600))
	// 第一次初始化的 guard 已获确认，进程在其余分区落盘前退出。
	store := ingest.NewStoreFromJS(js)
	g, err := store.InitGuard(ctx, ingest.Guard{Epoch: epochID, BlockSize: p.P3.BlockSize, Partition: 1})
	require.NoError(t, err)
	_, err = natsinit.Init(ctx, js, 1, p)
	require.NoError(t, err)
	b, err := ingest.ReadBaseline(path)
	require.NoError(t, err)
	require.Equal(t, g, b.Guards[1])
	require.NotEqual(t, g.GuardSeq, b.Guards[0].GuardSeq)
	require.NoFileExists(t, path+".pending")
}

func TestP3NewSinkRequiresUnusedStream(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	p := activationPlan(t)
	js := newJetStream(t)
	initial := p
	initial.P3.SinkGroups = ""
	_, err := natsinit.Init(ctx, js, 1, initial)
	require.NoError(t, err)
	_, err = natsinit.Init(ctx, js, 1, p)
	require.NoError(t, err)
	const stream = "SINK_default"
	_, err = js.Publish(ctx, "sink.0190f3c27a4b7c3d8e5f0123456789ab.target", []byte("event"))
	require.NoError(t, err)
	require.NoError(t, js.DeleteConsumer(ctx, stream, "rule-sink-default"))
	_, err = natsinit.Init(ctx, js, 1, p)
	require.ErrorIs(t, err, jetstream.ErrConsumerNotFound)
}

func TestP3RecoveryIgnoresVerifySlotTail(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	p := activationPlan(t)
	js := newJetStream(t)
	_, err := natsinit.Init(ctx, js, 1, p)
	require.NoError(t, err)
	b, err := ingest.ReadBaseline(p.P3.BaselinePath)
	require.NoError(t, err)
	store := ingest.NewStoreFromJS(js)
	_, err = js.Publish(ctx, mq.UplinkSubject(0), []byte("uplink"))
	require.NoError(t, err)
	g, err := store.AdvanceGuard(ctx, b.Guards[0], 1)
	require.NoError(t, err)
	slot := "ingest.control.0190f3c27a4b7c3d8e5f0123456789aa.0.verify.0"
	ack, err := js.Publish(ctx, slot, []byte("comparison"))
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "evidence.json")
	r, err := natsinit.ExportGuardEvidence(ctx, js, p, path)
	require.NoError(t, err)
	require.Equal(t, g, r.Guards[0])
	require.EqualValues(t, ack.Sequence, r.GuardStream.LastSeq)
	require.Greater(t, r.GuardStream.LastSeq, g.GuardSeq)
	_, err = store.AdvanceGuard(ctx, g, 2)
	require.NoError(t, err)
	_, err = natsinit.ExportGuardEvidence(ctx, js, p, path+".bad")
	require.ErrorContains(t, err, "边界")
	require.NoFileExists(t, path+".bad")
}
