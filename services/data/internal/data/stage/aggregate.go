package stage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"maps"
	"slices"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/oss"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/ruleagg"
)

// Bucket 仅包含工作对象需要的三个动作，不能生成签名下载地址。
type Bucket interface {
	Put(ctx context.Context, key oss.Key, data []byte, contentType string) error
	Get(ctx context.Context, key oss.Key, limit int64) ([]byte, error)
	Delete(ctx context.Context, key oss.Key) error
}

// Aggregates 在固定前缀下读写版本化的不可变中间状态。
type Aggregates struct{ Bucket Bucket }

const maxAggregateBytes = 64 << 10

func aggregateKey(r ruleagg.Ref) (oss.Key, error) {
	if r.ReadID.Version() != 7 || r.AttemptID.Version() != 7 {
		return oss.Key{}, biz.ErrPermissionDenied
	}
	return oss.TenantKey(r.TenantID, "data", "aggregate-stage", r.ReadID.String(), r.AttemptID.String())
}

// Put 写入新的 UUIDv7 键，仅在确定成功后给出可用的摘要。
func (a Aggregates) Put(ctx context.Context, r ruleagg.Ref, digest [32]byte, s ruleagg.State) (ruleagg.Ref, error) {
	key, err := aggregateKey(r)
	if err != nil {
		return ruleagg.Ref{}, err
	}
	wire := &datav1.AggregateStage{
		FormatVersion: 1, ProgressDigest: digest[:],
		Metrics: make([]*datav1.StagedMetric, len(s.Metrics)), PendingTs: s.PendingTS,
	}
	for i, m := range s.Metrics {
		wire.Metrics[i], err = encodeMetric(m, false)
		if err != nil {
			return ruleagg.Ref{}, err
		}
	}
	for _, idx := range slices.Sorted(maps.Keys(s.Winners)) {
		if idx < 0 || idx >= 100 {
			return ruleagg.Ref{}, biz.ErrUnavailable
		}
		h := s.Winners[idx]
		wire.Candidates = append(wire.Candidates, &datav1.AggregateCandidate{
			DeviceIndex: int32(idx),
			ReceiveTs:   h.ReceiveTS, Mid: h.MID.String(), Value: number(h.Value),
		})
	}
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(wire)
	if err != nil || len(data) > maxAggregateBytes {
		return ruleagg.Ref{}, biz.ErrUnavailable.WithCause(err)
	}
	if a.Bucket == nil {
		return ruleagg.Ref{}, biz.ErrUnavailable
	}
	if err := a.Bucket.Put(ctx, key, data, "application/x-protobuf"); err != nil {
		return ruleagg.Ref{}, biz.ErrUnavailable.WithCause(err)
	}
	r.Digest = sha256.Sum256(data)
	return r, nil
}

// Get 在还原任何统计项前核实对象和进度摘要。
func (a Aggregates) Get(ctx context.Context, r ruleagg.Ref, digest [32]byte) (ruleagg.State, error) {
	key, err := aggregateKey(r)
	if err != nil {
		return ruleagg.State{}, err
	}
	if a.Bucket == nil {
		return ruleagg.State{}, biz.ErrUnavailable
	}
	data, err := a.Bucket.Get(ctx, key, maxAggregateBytes)
	if errors.Is(err, oss.ErrNotFound) {
		return ruleagg.State{}, ruleagg.ErrMissing
	}
	if err != nil || sha256.Sum256(data) != r.Digest {
		return ruleagg.State{}, biz.ErrUnavailable.WithCause(err)
	}
	wire := new(datav1.AggregateStage)
	if proto.Unmarshal(data, wire) != nil || wire.FormatVersion != 1 || !bytes.Equal(wire.ProgressDigest, digest[:]) {
		return ruleagg.State{}, biz.ErrUnavailable
	}
	return decodeState(wire)
}

func decodeState(w *datav1.AggregateStage) (ruleagg.State, error) {
	if len(w.Metrics) == 0 || len(w.Metrics) > 100 || (w.PendingTs != nil) != (len(w.Candidates) > 0) {
		return ruleagg.State{}, biz.ErrUnavailable
	}
	s := ruleagg.State{
		PendingTS: w.PendingTs, Metrics: make([]analytics.Metric, len(w.Metrics)),
		Winners: make(map[int]ruleagg.Head),
	}
	for i, x := range w.Metrics {
		m, err := decodeMetric(x, false)
		if err != nil {
			return ruleagg.State{}, err
		}
		s.Metrics[i] = m
	}
	prev := -1
	for _, c := range w.Candidates {
		i := int(c.GetDeviceIndex())
		id, err := idgen.Parse(c.GetMid())
		v := value(c.GetValue())
		if err != nil || id == uuid.Nil || i <= prev || i >= len(w.Metrics) || !analytics.Numeric(v) {
			return ruleagg.State{}, biz.ErrUnavailable
		}
		s.Winners[i] = ruleagg.Head{ReceiveTS: c.ReceiveTs, MID: id, Value: v}
		prev = i
	}
	return s, nil
}

// Delete 只能清理已经由事务解除引用的本用途对象。
func (a Aggregates) Delete(ctx context.Context, r ruleagg.Ref) error {
	key, err := aggregateKey(r)
	if err != nil {
		return err
	}
	if a.Bucket == nil {
		return biz.ErrUnavailable
	}
	return a.Bucket.Delete(ctx, key)
}
