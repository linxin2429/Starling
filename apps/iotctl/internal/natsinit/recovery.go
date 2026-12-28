package natsinit

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/apps/iotctl/internal/fsutil"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
)

// ExportGuardEvidence 停止 writer 后只读核实各分区当前的 guard。输出供 writer 核实已登记的
// 意图，禁止调用方指定流、查询任意键或改写进度。两次取样间有新写入时放弃整次读取。
func ExportGuardEvidence(
	ctx context.Context, js jetstream.JetStream, p Plan, path string,
) (ingest.GuardRecovery, error) {
	var r ingest.GuardRecovery
	if p.P3.SourceEpoch == "" || path == "" {
		return r, errors.New("natsinit: 需要已激活的来源代与证据输出路径")
	}
	if err := p.Validate(); err != nil {
		return r, err
	}
	b, err := ingest.ReadBaseline(p.P3.BaselinePath)
	if err != nil {
		return r, err
	}
	if err := p.verifyBaseline(ctx, js, b); err != nil {
		return r, err
	}
	r.CapturedAt = p.now()
	r.GuardStream, err = position(ctx, js, mq.StreamProcGuard, false)
	if err != nil {
		return r, err
	}
	store := ingest.NewStoreFromJS(js)
	for part := range b.Uplink {
		g, err := store.ReadGuard(ctx, b.Epoch, part)
		if err != nil {
			return r, fmt.Errorf("natsinit: 分区 %d 的关闭证据不可用: %w", part, err)
		}
		r.Guards = append(r.Guards, g)
	}
	last, err := position(ctx, js, mq.StreamProcGuard, false)
	if err != nil {
		return r, err
	}
	if last != r.GuardStream {
		return r, errors.New("natsinit: 观测期间关闭边界仍在变化")
	}
	if err := r.Validate(b); err != nil {
		return r, err
	}
	raw, err := json.Marshal(r)
	if err != nil {
		return r, fmt.Errorf("natsinit: 编码边界证据: %w", err)
	}
	if err := fsutil.WriteFile(path, raw, fsutil.SecretPerm, false); err != nil {
		return r, fmt.Errorf("natsinit: 写入边界证据: %w", err)
	}
	return r, nil
}

func (p Plan) now() time.Time {
	if p.Clock != nil {
		return p.Clock.Now().UTC()
	}
	return clock.Real().Now().UTC()
}
