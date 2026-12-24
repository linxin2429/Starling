package biz

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// 状态落库（device-status，设计第 5.3、6.6 节）：processor 产出的状态事件按 epoch 与状态秩合并写入连接状态；激活时间与
// 合并结果解耦，取已处理的状态事件中最早的事件时间。写入不递增设备 revision（etag 不变），不需要 inbox：条件 UPSERT 对重投
// 与并发投递天然幂等。

// 连接状态行的字段上限（device_connectivity 的 CHECK 约束，第 8.2 节）。
const (
	maxStatusReasonBytes   = 32
	maxStatusProtocolBytes = 16
)

// ErrStatusInvalid 表示状态事件格式非法或租户不一致：重投不会改变结果，消费者按永久错误转入 DLQ（计为 invalid）。
var ErrStatusInvalid = errors.New("device: 状态事件非法")

// StatusEvent 是一条已解码的状态事件（DeviceEvent STATUS）。
type StatusEvent struct {
	// TenantID 为设备所属租户（subject 的租户段、ce-tenant 与消息体 tenant_id 一致）。
	TenantID uuid.UUID
	// DeviceID 为设备 ID。
	DeviceID uuid.UUID
	// State 为连接状态（online、offline、sleeping）。
	State ConnState
	// Epoch 为会话 epoch（≥ 0）。
	Epoch int64
	// Reason 为变化原因（≤ 32 字节）。
	Reason string
	// Protocol 为接入协议的小写名（≤ 16 字节，可空）。
	Protocol string
	// EventTime 为事件时间（连接状态的 change_time 与激活时间的取值）。
	EventTime time.Time
}

// Rank 返回连接状态在同一 epoch 内的秩（第 5.3 节）：ONLINE 1 < SLEEPING 2 < OFFLINE 3；其他取值为 0。
func (s ConnState) Rank() int {
	switch s {
	case ConnOnline:
		return 1
	case ConnSleeping:
		return 2
	case ConnOffline:
		return 3
	default:
		return 0
	}
}

// StatusSupersedes 判断事件 (epoch, state) 是否覆盖已存的 (storedEpoch, stored)：epoch 更大，或 epoch 相同且状态秩更大
// （第 5.3 节合并规则；data 的条件 UPSERT 以同一规则写在 SQL 中）。
func StatusSupersedes(storedEpoch int64, stored ConnState, epoch int64, state ConnState) bool {
	return epoch > storedEpoch || epoch == storedEpoch && state.Rank() > stored.Rank()
}

// Validate 校验事件的字段（状态取值、epoch、原因与协议的长度且不含 NUL、事件时间）；非法时返回包装 ErrStatusInvalid 的错误。
func (ev StatusEvent) Validate() error {
	switch {
	case ev.TenantID == uuid.Nil || ev.DeviceID == uuid.Nil:
		return fmt.Errorf("%w: 缺少租户或设备 ID", ErrStatusInvalid)
	case ev.State.Rank() == 0:
		return fmt.Errorf("%w: 连接状态 %q 未知", ErrStatusInvalid, ev.State)
	case ev.Epoch < 0:
		return fmt.Errorf("%w: epoch %d 为负数", ErrStatusInvalid, ev.Epoch)
	case len(ev.Reason) > maxStatusReasonBytes:
		return fmt.Errorf("%w: reason 超过 %d 字节", ErrStatusInvalid, maxStatusReasonBytes)
	case len(ev.Protocol) > maxStatusProtocolBytes:
		return fmt.Errorf("%w: protocol 超过 %d 字节", ErrStatusInvalid, maxStatusProtocolBytes)
	case strings.ContainsRune(ev.Reason, 0) || strings.ContainsRune(ev.Protocol, 0):
		// NUL 是合法的 UTF-8（proto 解码能通过），但 PostgreSQL text 不接受（SQLSTATE 22021），写入失败会被当作暂时错误重投
		return fmt.Errorf("%w: reason 或 protocol 含 NUL", ErrStatusInvalid)
	case ev.EventTime.IsZero():
		return fmt.Errorf("%w: 缺少事件时间", ErrStatusInvalid)
	}
	return nil
}

// ConnectivityDeps 是状态落库用例的依赖。
type ConnectivityDeps struct {
	// Tx 为业务池的事务入口（device-status 的并发计入业务池预算，第 12 节）；Repo 绑定业务池。
	Tx      Transactor
	Repo    ConnectivityRepo
	Metrics ConnectivityMetrics
}

// ConnectivityUsecase 实现 device-status 的业务规则。
type ConnectivityUsecase struct{ d ConnectivityDeps }

// NewConnectivityUsecase 创建状态落库用例。
func NewConnectivityUsecase(d ConnectivityDeps) *ConnectivityUsecase {
	return &ConnectivityUsecase{d: d}
}

// Reject 记录一条非法的状态事件（格式错误、租户不一致），返回包装 ErrStatusInvalid 的错误（消费者转入 DLQ）。
func (uc *ConnectivityUsecase) Reject(err error) error {
	uc.d.Metrics.StatusEvent(StatusInvalid, ConnNone)
	if errors.Is(err, ErrStatusInvalid) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrStatusInvalid, err)
}

// Apply 处理一条状态事件（第 6.6 节），返回处理结果（StatusApplied / StatusStale / StatusIgnored）。事务内先对设备行
// FOR KEY SHARE（与删除设备的 FOR UPDATE 串行化，设备已删除时得到 0 行，不留下连接状态行），再按合并规则 UPSERT；
// 激活时间为空或晚于事件时间时写入激活时间，与 UPSERT 是否生效无关。字段非法时返回 ErrStatusInvalid（经 Reject 计数）；
// 数据库错误原样返回（消费者退避重投），结果只在提交后计数。
func (uc *ConnectivityUsecase) Apply(ctx context.Context, ev StatusEvent) (string, error) {
	if err := ev.Validate(); err != nil {
		return StatusInvalid, uc.Reject(err)
	}
	// 与 pgx 写入 timestamptz 的精度一致（微秒截断），避免对已写入的同一时间重复发出无效的 UPDATE
	ev.EventTime = ev.EventTime.UTC().Truncate(time.Microsecond)
	var result string
	err := uc.d.Tx.InTx(ctx, ev.TenantID, func(ctx context.Context) error {
		activated, found, err := uc.d.Repo.LockDevice(ctx, ev.TenantID, ev.DeviceID)
		if err != nil {
			return err
		}
		if !found {
			result = StatusIgnored
			return nil
		}
		applied, err := uc.d.Repo.MergeConnectivity(ctx, ev)
		if err != nil {
			return err
		}
		result = StatusStale
		if applied {
			result = StatusApplied
		}
		if activated == nil || activated.After(ev.EventTime) {
			return uc.d.Repo.SetActivateTime(ctx, ev.TenantID, ev.DeviceID, ev.EventTime)
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	uc.d.Metrics.StatusEvent(result, ev.State)
	return result, nil
}
