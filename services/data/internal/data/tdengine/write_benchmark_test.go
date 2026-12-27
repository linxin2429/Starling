package tdengine

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

type benchDirectory schema.Directory

func (d benchDirectory) Select(context.Context, uuid.UUID, time.Time) (route.Database, error) {
	return route.Database{Name: "iot_d90", KeepDays: 90}, nil
}

func (d benchDirectory) ForWrite(context.Context, schema.Key, int64, []string) (schema.Directory, error) {
	return schema.Directory(d), nil
}

type writeShape struct {
	name     string
	rows     int
	products int
	devices  int
	trace    bool
}

func (s writeShape) input() (ingest.Planner, []ingest.Message) {
	now := time.Unix(1800000000, 0).UTC()
	dir := benchDirectory{}
	points := make([]ingest.Point, 0, 10)
	for i := range 10 {
		name := "v" + strconv.Itoa(i)
		dir[name] = schema.Property{ID: name, Columns: []schema.Field{{Name: "c_" + name, Type: tsl.TypeDouble}}}
		points = append(points, ingest.Point{ID: name, Time: now, Value: float64(i)})
	}
	p := ingest.Planner{Clock: clock.NewFake(now), Routes: dir, Schemas: dir, Trace: route.Database{Name: schema.TraceDatabase, KeepDays: 15}}
	messages := make([]ingest.Message, s.rows)
	tenant := idgen.New()
	for i := range messages {
		d := ingest.Device{TenantID: tenant, ProductID: idgen.New(), DeviceID: idgen.New()}
		if i >= s.products {
			d.ProductID = messages[i%s.products].ProductID
		}
		if i >= s.devices {
			d = messages[i%s.devices].Device
		}
		m := ingest.Message{Device: d, Mid: idgen.New(), Received: now, At: now.Add(time.Duration(i) * time.Millisecond)}
		if s.trace {
			m.Stable = schema.Messages
			m.Values = map[string]any{"topic": "report", "code": int64(200), "event_count": int64(1), "payload": []byte("temperature")}
		} else {
			m.Points = points
		}
		messages[i] = m
	}
	return p, messages
}

// 在生产写入路径中比较每批规划、合并、分组、子表绑定和结果处理。驱动不执行 I/O。
func BenchmarkWriterPlanAndBind(b *testing.B) {
	for _, shape := range []writeShape{
		{"one", 1, 1, 1, false},
		{"distinct", 66, 66, 66, false},
		{"same", 66, 1, 66, false},
		{"trace", 100, 1, 100, true},
		{"repeated", 100, 1, 4, true},
		{"catchup", 1000, 1, 1000, true},
	} {
		b.Run(shape.name, func(b *testing.B) {
			planner, messages := shape.input()
			client := &batchClient{}
			writer := Writer{Client: client, Clock: planner.Clock}
			ctx := b.Context()
			rows, _ := planner.Prepare(ctx, messages)
			if len(rows) != shape.rows || len(ingest.Group(ingest.Merge(rows))) != shape.products {
				b.Fatal("基准输入行数或分组数错误")
			}
			b.ReportAllocs()
			for b.Loop() {
				rows, _ = planner.Prepare(ctx, messages)
				for _, batch := range ingest.Group(ingest.Merge(rows)) {
					if rejected, err := writer.Write(ctx, batch); err != nil || len(rejected) != 0 {
						b.Fatal("绑定失败", err)
					}
				}
			}
		})
	}
}
