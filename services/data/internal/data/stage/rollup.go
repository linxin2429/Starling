package stage

import (
	"context"
	"crypto/sha256"
	"errors"
	"slices"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/oss"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
)

// Rollups 的对象键由内部标识唯一派生，不接受调用方提供的路径。
type Rollups struct{ Bucket Bucket }

func rollupKey(b rollup.Batch) (oss.Key, error) {
	if b.GenerationID.Version() != 7 || b.ID.Version() != 7 {
		return oss.Key{}, rollup.ErrIntegrity
	}
	return oss.TenantKey(b.TenantID, "data", "rollup", b.GenerationID.String(), b.ID.String())
}

func rollupHeader(b rollup.Batch) *datav1.RollupBatch {
	grain := datav1.RollupGranularity_ROLLUP_GRANULARITY_HOUR
	if b.Granularity == "day" {
		grain = datav1.RollupGranularity_ROLLUP_GRANULARITY_DAY
	}
	ids := make([]string, len(b.Devices))
	for i, id := range b.Devices {
		ids[i] = id.String()
	}
	return &datav1.RollupBatch{
		FormatVersion: 1, TenantId: b.TenantID.String(), ProductId: b.ProductID.String(),
		GenerationId: b.GenerationID.String(), BatchId: b.ID.String(), PageNumber: b.Page - 1,
		WindowStartTime: timestamppb.New(b.Start),
		Granularity:     grain, DeviceIds: ids, PropertyPaths: slices.Clone(b.Paths),
	}
}

// Put 编码完整批次，确认 S3 写入成功后再返回可提交到 PG 的摘要。
func (r Rollups) Put(ctx context.Context, b rollup.Batch, metrics []analytics.Metric) (rollup.Batch, error) {
	if err := b.Validate(); err != nil || len(metrics) != b.Rows() {
		return rollup.Batch{}, rollup.ErrIntegrity
	}
	key, err := rollupKey(b)
	if err != nil {
		return rollup.Batch{}, err
	}
	wire := rollupHeader(b)
	for _, m := range metrics {
		cell, err := encodeMetric(m, true)
		if err != nil {
			return rollup.Batch{}, rollup.ErrIntegrity
		}
		wire.Metrics = append(wire.Metrics, cell)
	}
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(wire)
	if err != nil || len(data) > 1<<20 {
		return rollup.Batch{}, rollup.ErrIntegrity
	}
	if r.Bucket == nil {
		return rollup.Batch{}, biz.ErrUnavailable
	}
	if err = r.Bucket.Put(ctx, key, data, "application/x-protobuf"); err != nil {
		return rollup.Batch{}, biz.ErrUnavailable.WithCause(err)
	}
	b.Digest = sha256.Sum256(data)
	b.Size = int64(len(data))
	return b, nil
}

// Get 严格比较完整头部和摘要，包括产品、批次、版本、代次、设备序和路径序。
func (r Rollups) Get(ctx context.Context, b rollup.Batch) ([]analytics.Metric, error) {
	if b.Validate() != nil || b.Size < 1 || b.Size > 1<<20 {
		return nil, rollup.ErrIntegrity
	}
	key, err := rollupKey(b)
	if err != nil {
		return nil, err
	}
	if r.Bucket == nil {
		return nil, biz.ErrUnavailable
	}
	data, err := r.Bucket.Get(ctx, key, 1<<20)
	if errors.Is(err, oss.ErrNotFound) {
		return nil, rollup.ErrIntegrity
	}
	if err != nil {
		return nil, biz.ErrUnavailable.WithCause(err)
	}
	if int64(len(data)) != b.Size || sha256.Sum256(data) != b.Digest {
		return nil, rollup.ErrIntegrity
	}
	var wire datav1.RollupBatch
	if err = proto.Unmarshal(data, &wire); err != nil {
		return nil, rollup.ErrIntegrity
	}
	metrics := wire.Metrics
	wire.Metrics = nil
	if !proto.Equal(&wire, rollupHeader(b)) || len(metrics) != b.Rows() {
		return nil, rollup.ErrIntegrity
	}
	out := make([]analytics.Metric, len(metrics))
	for i, x := range metrics {
		m, err := decodeMetric(x, true)
		if err != nil {
			return nil, rollup.ErrIntegrity
		}
		out[i] = m
	}
	return out, nil
}

// Delete 只能在业务事务关闭候选代后删除该批次对象。
func (r Rollups) Delete(ctx context.Context, b rollup.Batch) error {
	key, err := rollupKey(b)
	if err != nil {
		return err
	}
	if r.Bucket == nil {
		return biz.ErrUnavailable
	}
	err = r.Bucket.Delete(ctx, key)
	if errors.Is(err, oss.ErrNotFound) {
		return nil
	}
	return err
}
