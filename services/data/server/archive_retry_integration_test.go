//go:build integration

package server

import (
	"context"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz/circuit"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

type unavailableArchive struct{}

func (unavailableArchive) Select(context.Context, uuid.UUID, time.Time) (route.Database, error) {
	return route.Database{}, ingest.ErrUnavailable
}

// 从已建好的 durable 拉取一条真实投递，保留消息头、分区、序号与处理结果。
func (r *recoveryRig) consumeOne(t *testing.T, writer *ingest.Writer) error {
	t.Helper()
	conn := r.job.Inspector.Conn
	metrics, err := newWriterMetrics(prometheus.NewRegistry())
	require.NoError(t, err)
	validator, err := protovalidate.New()
	require.NoError(t, err)
	c := service.Consumers{
		Clock: r.j.Clock, Metrics: metrics,
		Decoder: service.Decoder{Partitions: 1, SourceEpoch: r.j.Epoch, Validator: validator},
		Progress: &service.Progress{
			Epoch: r.j.Epoch, Clock: r.j.Clock, Metrics: metrics, Receipts: proof.ReceiptConfig{Partitions: 1},
			Journal: r.j, Evidence: pg.Evidence{DB: r.d.Writer, Clock: r.j.Clock},
			Pause: func() { t.Error("不应暂停来源证明") },
		},
	}
	writer.Planner.Clock = r.j.Clock
	writer.Breaker = circuit.New(circuit.Options{Clock: r.j.Clock, Failures: 2})
	writer.Gate = new(circuit.Gate)
	write := c.Batch(service.WriterTD, writer)
	result := make(chan error, 1)
	consumer, err := mq.NewConsumer(conn, mq.ConsumerSpec{
		Service: "data", Durable: service.WriterTD, Streams: mq.EventsStreamNames(1), BindExisting: true,
		FilterSubjects: []string{mq.EventsFilter()}, AckWait: time.Minute, MaxDeliver: 8, MaxAckPending: 6512,
		BatchSize: 1, MaxBatch: 1, MaxWait: time.Millisecond, Retry: mq.Backoff{Base: time.Minute, Max: time.Minute},
		BatchHandler: func(ctx context.Context, ds []*mq.Delivery) []error {
			errs := write(ctx, ds)
			result <- errs[0]
			return errs
		},
	})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()
	defer func() {
		cancel()
		require.NoError(t, <-done)
	}()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// 只有路由依赖不可用。即使此后消费者不再运行，物理位置也必须已经确认。
func (r *recoveryRig) archiveRetry(t *testing.T) {
	ctx := t.Context()
	conn := r.job.Inspector.Conn
	w := writerRig{tenant: idgen.New(), product: idgen.New(), device: idgen.New()}
	w.publish = mq.NewPublisher(conn, mq.PublisherOptions{Service: "processor"})
	now := r.j.Clock.Now().UTC().Truncate(time.Millisecond)
	msg := w.event(now)
	msg.Type, msg.ReceiveTime = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_LOG, msg.EventTime
	msg.Payload = &eventv1.DeviceEvent_Log{Log: &eventv1.DeviceLogReport{Entries: []*eventv1.DeviceLogEntry{{
		Time: msg.EventTime, Level: eventv1.DeviceLogLevel_DEVICE_LOG_LEVEL_INFO, Content: "启动",
	}}}}
	ev := w.deviceEvent(mq.EventTypeLog, mq.CETypeLogReported, msg)
	ev.Time = now
	ack := w.send(t, ev)
	err := r.consumeOne(t, &ingest.Writer{Planner: ingest.Planner{Routes: unavailableArchive{}}})
	require.ErrorIs(t, err, ingest.ErrUnavailable)
	require.False(t, mq.IsPermanent(err))
	var seq int64
	require.NoError(t, r.d.Writer.Conn(ctx).Raw(`SELECT contiguous_seq FROM ingest_progress
 WHERE source_epoch=? AND stream=?`, r.j.Epoch, ack.Stream).Scan(&seq).Error)
	require.EqualValues(t, ack.Sequence, seq)
	floor, err := conn.ConsumerAckFloor(ctx, ack.Stream, service.WriterTD)
	require.NoError(t, err)
	require.Zero(t, floor)
}

type unavailableMirror struct{}

func (unavailableMirror) Select(context.Context, uuid.UUID, time.Time) (route.Database, error) {
	return route.Database{Name: "iot_d30", KeepDays: 30}, nil
}

func (unavailableMirror) ForWrite(context.Context, schema.Key, int64, []string) (schema.Directory, error) {
	return schema.Directory{"rpm": {ID: "rpm", Columns: []schema.Field{{Name: "c_rpm", Type: tsl.TypeInt}}}}, nil
}

func (unavailableMirror) Write(_ context.Context, b ingest.Batch) (ingest.Rejected, error) {
	if b.Target.IsMirror() {
		return nil, ingest.ErrUnavailable
	}
	return nil, nil
}

// 旧版原始查询不读取镜像缺口。新点写成后，不论镜像等待重试还是缺少资格，旧点都须被排除。
func (r *recoveryRig) mirrorGap(t *testing.T, missing bool) {
	ctx := t.Context()
	w := writerRig{tenant: idgen.New(), product: idgen.New(), device: idgen.New()}
	w.publish = mq.NewPublisher(r.job.Inspector.Conn, mq.PublisherOptions{Service: "processor"})
	now := r.j.Clock.Now().UTC().Truncate(time.Millisecond)
	old := now.Add(-28*24*time.Hour - 12*time.Hour)
	older, current := textPoint("旧值"), rpm(55)
	older.SampleTime, older.RuleEligible = timestamppb.New(old), new(false)
	current.SampleTime = timestamppb.New(now)
	if !missing {
		current.RuleEligible = new(true)
	}
	msg := w.event(now)
	msg.Type, msg.ReceiveTime = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY, msg.EventTime
	msg.Payload = &eventv1.DeviceEvent_Property{Property: &eventv1.PropertyReport{
		ThingModelVersion: 1, SourceEpoch: r.j.Epoch.String(), SourcePartition: new(uint32), SourceSeq: 1,
		Points: []*eventv1.PropertyPoint{older, current},
	}}
	ev := w.deviceEvent(mq.EventTypeProp, mq.CETypePropertyReported, msg)
	ev.Time = now
	ack := w.send(t, ev)
	dep := unavailableMirror{}
	err := r.consumeOne(t, &ingest.Writer{
		Planner: ingest.Planner{Routes: dep, Schemas: dep}, Sink: dep, Timeout: time.Second,
	})
	if missing {
		require.NoError(t, err)
	} else {
		require.ErrorIs(t, err, ingest.ErrUnavailable)
		require.False(t, mq.IsPermanent(err))
	}
	var seq int64
	require.NoError(t, r.d.Writer.Conn(ctx).Raw(`SELECT contiguous_seq FROM ingest_progress
 WHERE source_epoch=? AND stream=?`, r.j.Epoch, ack.Stream).Scan(&seq).Error)
	require.Zero(t, seq)
	var mask int
	var floor time.Time
	require.NoError(t, r.d.App.InTx(db.WithTenant(ctx, w.tenant.String()), func(ctx context.Context) error {
		tx := r.d.App.Conn(ctx)
		if err := tx.Raw("SELECT sources FROM coverage_gap WHERE tenant_id=?", w.tenant).Scan(&mask).Error; err != nil {
			return err
		}
		return tx.Raw(`SELECT complete_from FROM data_coverage WHERE tenant_id=? AND source='raw'
 AND source_epoch=? AND product_id IS NULL AND property_path IS NULL`, w.tenant, r.j.Epoch).Scan(&floor).Error
	}))
	require.Equal(t, coverage.MirrorGap, mask)
	require.True(t, floor.Equal(old.Add(time.Millisecond)), "旧版原始查询未排除已丢弃的时刻")
}
