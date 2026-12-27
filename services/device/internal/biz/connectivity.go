package biz

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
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

// Check 校验一条已解码的事件。字段非法时计数并返回包装 ErrStatusInvalid 的错误。
func (uc *ConnectivityUsecase) Check(ev StatusEvent) error {
	if err := ev.Validate(); err != nil {
		return uc.Reject(err)
	}
	return nil
}

// statusMerge 是一批状态事件按设备合并后的写入内容。
type statusMerge struct {
	ids    []uuid.UUID // 升序，决定加锁顺序。
	latest map[uuid.UUID]StatusEvent
	first  map[uuid.UUID]time.Time
	// leading 标记按到达顺序能取代同批前面事件的事件，它们与该设备最终写入的结果相同，其余必然过期。
	leading []bool
}

func mergeStatus(evs []StatusEvent) statusMerge {
	m := statusMerge{
		latest: make(map[uuid.UUID]StatusEvent, len(evs)), first: make(map[uuid.UUID]time.Time, len(evs)),
		leading: make([]bool, len(evs)),
	}
	for i, ev := range evs {
		// 与 pgx 写入 timestamptz 的精度一致（微秒截断），避免对已写入的同一时间重复发出无效的 UPDATE
		ev.EventTime = ev.EventTime.UTC().Truncate(time.Microsecond)
		cur, seen := m.latest[ev.DeviceID]
		if !seen {
			m.ids = append(m.ids, ev.DeviceID)
		}
		if !seen || StatusSupersedes(cur.Epoch, cur.State, ev.Epoch, ev.State) {
			m.latest[ev.DeviceID], m.leading[i] = ev, true
		}
		if t, ok := m.first[ev.DeviceID]; !ok || ev.EventTime.Before(t) {
			m.first[ev.DeviceID] = ev.EventTime
		}
	}
	slices.SortFunc(m.ids, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) })
	return m
}

// pending 返回存在的设备待写入的连接状态，以及激活时间为空或更晚、需要写入激活时间的设备。
func (m *statusMerge) pending(found map[uuid.UUID]*time.Time) ([]StatusEvent, []Activation) {
	rows := make([]StatusEvent, 0, len(found))
	var activations []Activation
	for _, id := range m.ids {
		activated, ok := found[id]
		if !ok {
			continue
		}
		rows = append(rows, m.latest[id])
		if activated == nil || activated.After(m.first[id]) {
			activations = append(activations, Activation{DeviceID: id, Time: m.first[id]})
		}
	}
	return rows, activations
}

// Apply 在一个事务内处理同一租户的一批已校验的状态事件（第 6.6 节），按输入顺序返回每条的处理结果（StatusApplied /
// StatusStale / StatusIgnored）。事务内先对设备行 FOR KEY SHARE（与删除设备的 FOR UPDATE 串行化，已删除的设备得不到行，
// 不留下连接状态行），再按合并规则 UPSERT；激活时间为空或晚于事件时间时写入激活时间，与 UPSERT 是否生效无关。
// 最终状态与逐条处理相同。数据库错误原样返回（消费者整批退避重投），结果只在提交后计数。
func (uc *ConnectivityUsecase) Apply(ctx context.Context, tenantID uuid.UUID, evs []StatusEvent) ([]string, error) {
	m := mergeStatus(evs)
	var (
		found   map[uuid.UUID]*time.Time
		applied []uuid.UUID
	)
	err := uc.d.Tx.InTx(ctx, tenantID, func(ctx context.Context) error {
		var err error
		if found, err = uc.d.Repo.LockDevices(ctx, tenantID, m.ids); err != nil {
			return err
		}
		rows, activations := m.pending(found)
		if len(rows) == 0 {
			return nil
		}
		if applied, err = uc.d.Repo.MergeConnectivity(ctx, tenantID, rows); err != nil {
			return err
		}
		if len(activations) == 0 {
			return nil
		}
		return uc.d.Repo.SetActivateTimes(ctx, tenantID, activations)
	})
	if err != nil {
		return nil, err
	}
	written := make(map[uuid.UUID]bool, len(applied))
	for _, id := range applied {
		written[id] = true
	}
	results := make([]string, len(evs))
	for i, ev := range evs {
		_, exists := found[ev.DeviceID]
		switch {
		case !exists:
			results[i] = StatusIgnored
		case m.leading[i] && written[ev.DeviceID]:
			results[i] = StatusApplied
		default:
			results[i] = StatusStale
		}
		uc.d.Metrics.StatusEvent(results[i], ev.State)
	}
	return results, nil
}
