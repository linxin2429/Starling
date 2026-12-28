// Package valkey 通过 pkg/latest 的受限读写句柄访问最新值键。
package valkey

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/latest"
	"github.com/linxin2429/Starling/services/data/internal/biz/circuit"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	backfill "github.com/linxin2429/Starling/services/data/internal/biz/latest"
)

// Store 只在 writer 单元装配。
type Store struct{ Writer *latest.Writer }

func toPoints(points []ingest.Point) ([]*eventv1.PropertyPoint, error) {
	out := make([]*eventv1.PropertyPoint, 0, len(points))
	for _, p := range points {
		value := new(eventv1.PropertyValue)
		switch v := p.Value.(type) {
		case int64:
			value.Value = &eventv1.PropertyValue_IntValue{IntValue: v}
		case float64:
			value.Value = &eventv1.PropertyValue_DoubleValue{DoubleValue: v}
		case string:
			value.Value = &eventv1.PropertyValue_StringValue{StringValue: v}
		case ingest.JSON:
			value.Value = &eventv1.PropertyValue_JsonValue{JsonValue: string(v)}
		case bool:
			value.Value = &eventv1.PropertyValue_BoolValue{BoolValue: v}
		default:
			return nil, ingest.ErrInvalid
		}
		out = append(out, &eventv1.PropertyPoint{
			PropertyId: p.ID, SampleTime: timestamppb.New(p.Time),
			Value: value, RuleEligible: p.Eligible,
		})
	}
	return out, nil
}

func classifyLatest(err error) error {
	if errors.Is(err, latest.ErrUnavailable) {
		return errors.Join(backfill.ErrUnavailable, err)
	}
	return err
}

// Apply 按属性采样时间原子合并整批实时值。取值类型无效的上报不提交，其余照常写入。
func (s Store) Apply(ctx context.Context, reports []backfill.Report) []backfill.Merged {
	merged := make([]backfill.Merged, len(reports))
	updates := make([]latest.Update, 0, len(reports))
	index := make([]int, 0, len(reports))
	for i := range reports {
		r := &reports[i]
		points, err := toPoints(r.Points)
		if err != nil {
			merged[i].Err = err
			continue
		}
		updates = append(updates, latest.Update{
			TenantID: r.TenantID, DeviceID: r.DeviceID, Points: points,
			ProductID: r.ProductID, MID: r.MID, ReceiveTime: r.Received, ModelVersion: r.Version, Backfill: r.Backfill,
		})
		index = append(index, i)
	}
	for i, r := range s.Writer.Apply(ctx, updates) {
		merged[index[i]].Complete = r.Complete
		merged[index[i]].FillID, merged[index[i]].FillTime = r.FillID, r.FillTime
		if r.Err != nil {
			merged[index[i]].Err = fmt.Errorf("写入 Valkey: %w", classifyLatest(r.Err))
		}
	}
	return merged
}

// MarkBackfilled 合并最新值，并在同一脚本内置完整标记。
func (s Store) MarkBackfilled(ctx context.Context, d ingest.Device, values []ingest.Point) error {
	points, err := toPoints(values)
	if err != nil {
		return err
	}
	if err := s.Writer.MarkBackfilled(ctx, d.TenantID, d.DeviceID, points); err != nil {
		return fmt.Errorf("回填 Valkey: %w", classifyLatest(err))
	}
	return nil
}

// Probe 写到最近失败设备的相同 slot，探测键由独立 TTL 回收。
func (s Store) Probe(ctx context.Context, target circuit.Target) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := s.Writer.Probe(ctx, target.TenantID, target.ID); err != nil {
		return fmt.Errorf("探测最新值写入: %w", err)
	}
	return nil
}

// MarkProofBackfilled 仅能传递普通历史查询前后均已核实的证据。Valkey 在提交时再次检查本次填充身份。
func (s Store) MarkProofBackfilled(ctx context.Context, t backfill.Trigger,
	values []ingest.Point, proof backfill.Verification,
) error {
	points, err := toPoints(values)
	if err != nil {
		return err
	}
	err = s.Writer.MarkProofBackfilled(ctx, t.TenantID, t.DeviceID, points, latest.BackfillEvidence{
		FillID: t.FillID, HistoryComplete: proof.Complete, CheckpointReady: proof.Accelerated,
	})
	if err != nil {
		return fmt.Errorf("核实最新值回填: %w", classifyLatest(err))
	}
	return nil
}
