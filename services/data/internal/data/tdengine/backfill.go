package tdengine

import (
	"context"
	"errors"
	"fmt"
	"time"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/latest"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// Load 查询单设备在一个档位库的全部最新属性，连续分块读取共用同一时限。
func (r *Reads) Load(ctx context.Context, d ingest.Device, db route.Database, dir schema.Directory,
	now time.Time,
) (latest.Samples, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	release, err := r.acquire(ctx)
	if err != nil {
		return latest.Samples{}, err
	}
	var pending <-chan struct{}
	read := latestRead{LatestRequest: LatestRequest{
		TenantID: d.TenantID, ProductID: d.ProductID, DeviceID: d.DeviceID, Database: db,
		Directory: dir, Now: now, Pending: func(done <-chan struct{}) { pending = done },
	}}
	values, err := read.values(ctx, r.Client)
	release(pending)
	if err != nil {
		if errors.Is(err, tdx.ErrUnavailable) {
			return latest.Samples{}, errors.Join(ingest.ErrUnavailable, err)
		}
		return latest.Samples{}, fmt.Errorf("回填查询: %w", err)
	}
	points := make([]ingest.Point, 0, len(values))
	for id, v := range values {
		p := ingest.Point{ID: id, Time: v.SampleTime}
		switch raw := v.Value.GetValue().(type) {
		case *eventv1.PropertyValue_IntValue:
			p.Value = raw.IntValue
		case *eventv1.PropertyValue_DoubleValue:
			p.Value = raw.DoubleValue
		case *eventv1.PropertyValue_BoolValue:
			p.Value = raw.BoolValue
		case *eventv1.PropertyValue_StringValue:
			p.Value = raw.StringValue
		case *eventv1.PropertyValue_JsonValue:
			p.Value = ingest.JSON(raw.JsonValue)
		default:
			return latest.Samples{}, schema.ErrInvalidSchema
		}
		points = append(points, p)
	}
	return latest.Samples{Points: points, AllColumns: !read.clipped}, nil
}
