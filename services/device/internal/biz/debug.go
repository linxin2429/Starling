package biz

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/protocol/topic"
)

// 在线调试（设计第 6.13 节）在请求截止前给发布、失败审计及返回响应分别预留 2 秒、1 秒和 500 毫秒。
const (
	debugRequestTimeout = 5 * time.Second
	debugPublishTimeout = 2 * time.Second
	debugAuditTimeout   = time.Second
	debugReserve        = debugPublishTimeout + debugAuditTimeout + 500*time.Millisecond
	maxDebugBytes       = 64 << 10
)

// DebugInput 表示一次调试注入。TenantID 来自调用主体，Topic 是完整的 MQTT Topic。
type DebugInput struct {
	TenantID, DeviceID uuid.UUID
	Topic              string
	Payload            []byte
}

// DeviceDebugAudit 只记录定位报文所需的摘要，原始内容不进入数据库。
type DeviceDebugAudit struct {
	MID         uuid.UUID
	Topic       string
	PayloadSize int32
}

// DebugDeps 是在线调试的依赖。
type DebugDeps struct {
	Devices  DebugDeviceReader
	Products TopicClasses
	Injector UplinkInjector
	Limiter  RateLimiter
	Tx       Transactor
	Auditor  Auditor
	Clock    Clock
	IDs      IDGenerator
}

// DebugUsecase 实现仅以设备自身身份进行的模拟上行注入。
type DebugUsecase struct{ d DebugDeps }

// NewDebugUsecase 创建在线调试用例。
func NewDebugUsecase(d DebugDeps) *DebugUsecase { return &DebugUsecase{d: d} }

// Inject 先限流与核实设备、产品和 Topic，提交审计后同步发布。调用方取消只影响提交前的准备阶段。
// 一旦进入发布阶段即返回本次 mid 供追踪，只有成功响应或结果未知的 TIMEOUT 向客户端披露 mid。
func (uc *DebugUsecase) Inject(ctx context.Context, in DebugInput) (uuid.UUID, error) {
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = uc.d.Clock.Now().Add(debugRequestTimeout)
	}
	if in.Topic == "" || len(in.Topic) > topic.MaxTopicBytes {
		return uuid.Nil, InvalidField("topic", "Topic 长度须为 1～256 字节")
	}
	if len(in.Payload) == 0 || len(in.Payload) > maxDebugBytes {
		return uuid.Nil, InvalidField("payload", "原始报文长度须为 1～65536 字节")
	}
	if err := uc.d.Limiter.AllowN(ctx, in.TenantID, 1); err != nil {
		return uuid.Nil, err
	}
	cutoff := deadline.Add(-debugReserve)
	prepareCtx, cancel := context.WithDeadline(ctx, cutoff)
	defer cancel()
	if err := prepareCtx.Err(); err != nil {
		return uuid.Nil, ErrUnavailable.WithCause(err)
	}
	device, err := uc.check(prepareCtx, in)
	if err != nil {
		return uuid.Nil, err
	}
	mid := uc.d.IDs.New()
	publish, err := uc.d.Injector.Prepare(device, mid, in.Topic, in.Payload)
	if err != nil {
		return uuid.Nil, err
	}
	entry := deviceAudit(device, "debug_requested")
	entry.New = &DeviceDebugAudit{
		MID: mid, Topic: in.Topic, PayloadSize: int32(len(in.Payload)), //nolint:gosec // 长度已限制为 64 KiB
	}
	if err := uc.record(prepareCtx, entry); err != nil {
		return uuid.Nil, ErrUnavailable.WithCause(err)
	}
	// 提交事务可能在截止时间之后才返回成功。此时不能再注入，即使审计已经持久化。
	if !uc.d.Clock.Now().Before(cutoff) {
		return uuid.Nil, ErrUnavailable.WithCause(context.DeadlineExceeded)
	}
	cancel()
	return mid, uc.publish(context.WithoutCancel(ctx), publish, entry)
}

func (uc *DebugUsecase) check(ctx context.Context, in DebugInput) (*Device, error) {
	device, err := uc.d.Devices.Get(ctx, in.TenantID, in.DeviceID)
	if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) || errorx.ReasonOf(err) == errorx.ReasonTimeout {
		return nil, ErrUnavailable.WithCause(errors.Join(ctx.Err(), err))
	}
	if err != nil {
		return nil, err
	}
	if !device.Enabled {
		return nil, ErrDeviceDisabled
	}
	classes, err := uc.d.Products.Classes(ctx, device)
	if err != nil || ctx.Err() != nil {
		return nil, debugProductError(ctx, err)
	}
	if err := uc.checkTopic(ctx, device, classes, in.Topic); err != nil {
		return nil, err
	}
	return device, nil
}

func (uc *DebugUsecase) checkTopic(ctx context.Context, device *Device, classes []topic.Class, name string) error {
	acl := topic.ACL{ProductKey: device.ProductKey, DeviceName: device.Name, Classes: classes}
	info, allowed := acl.CanPublish(name)
	if info.Kind == 0 {
		if _, err := topic.Classify(name); errors.Is(err, topic.ErrInvalidName) {
			return InvalidField("topic", "Topic 名称不合法")
		}
	}
	own := info.ProductKey == device.ProductKey && info.DeviceName == device.Name
	if info.Kind == topic.KindUser && own && !allowed {
		fresh, changed, err := uc.d.Products.RecheckClasses(ctx, device)
		if err != nil || ctx.Err() != nil {
			return debugProductError(ctx, err)
		}
		if changed {
			acl.Classes = fresh
			_, allowed = acl.CanPublish(name)
		}
	}
	if allowed && !info.Reply && debugKind(info.Kind) {
		return nil
	}
	return ErrDeviceDebugTopicNotAllowed.WithMetadata("topic", name)
}

func debugKind(kind topic.Kind) bool {
	switch kind {
	case topic.KindPropertyPost, topic.KindEventPost, topic.KindBatchPost, topic.KindUpRaw, topic.KindUser:
		return true
	default:
		return false
	}
}

func debugProductError(ctx context.Context, err error) error {
	if ctx.Err() == nil && errors.Is(err, ErrProductNotInCatalog) {
		return ErrDeviceProductNotFound
	}
	return ErrUnavailable.WithCause(errors.Join(ctx.Err(), err))
}

func (uc *DebugUsecase) record(ctx context.Context, entry AuditEntry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return uc.d.Tx.InTx(ctx, entry.TenantID, func(ctx context.Context) error {
		return uc.d.Auditor.Record(ctx, entry)
	})
}

func (uc *DebugUsecase) publish(ctx context.Context, publish PublishUplink, entry AuditEntry) error {
	pubCtx, cancel := context.WithTimeout(ctx, debugPublishTimeout)
	err := publish(pubCtx)
	cancel()
	if err == nil {
		return nil
	}
	entry.Action = "debug_failed"
	entry.ErrorReason = errorx.ReasonOf(err)
	auditCtx, cancelAudit := context.WithTimeout(ctx, debugAuditTimeout)
	defer cancelAudit()
	if auditErr := uc.record(auditCtx, entry); auditErr != nil {
		// 对外保留发布结果以及可供检索的 mid，追加的审计故障只交给边界日志。
		return errors.Join(err, fmt.Errorf("调试发布失败审计: %w", auditErr))
	}
	return err
}
