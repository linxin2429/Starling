package audit

import (
	"context"
	"errors"
	"fmt"

	"github.com/linxin2429/Starling/pkg/mq"
)

// DirectRecorder 用于没有业务数据库事务的操作，审计结果同步写入 AUDIT 流。可并发使用。
type DirectRecorder struct {
	builder *Recorder
	pub     *mq.Publisher
}

// NewDirectRecorder 为 ADR-0043 规定的同步审计场景创建记录器。
// 涉及业务事务时应使用 NewRecorder，以保证业务变更和审计同成同败。
func NewDirectRecorder(service string, pub *mq.Publisher, opts ...Option) (*DirectRecorder, error) {
	if pub == nil {
		return nil, errors.New("audit: 缺少审计发布器")
	}
	builder, err := newRecorder(service, opts)
	if err != nil {
		return nil, err
	}
	return &DirectRecorder{builder: builder, pub: pub}, nil
}

// Publish 校验并脱敏后发布审计事件，收到 JetStream 确认后才返回成功。
// 应答丢失时消息可能已写入，调用方须遵循业务约定处理结果未知的情况。
func (r *DirectRecorder) Publish(ctx context.Context, entry Entry) error {
	ev, err := r.builder.event(ctx, entry)
	if err != nil {
		return err
	}
	if _, err := r.pub.Publish(ctx, ev); err != nil {
		return fmt.Errorf("audit: 同步发布审计记录: %w", err)
	}
	return nil
}
