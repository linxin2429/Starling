package workflow

import (
	"context"
	"errors"
	"time"

	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

// SourcePosition 取自实际投递的物理位置；同批连续成功的前序下界只在当前调用栈有效。
// 来自遥测日志时 Sequence 是帧序号，读者按次序处理并让同设备的后续观测等待未决，First 与它相同。
type SourcePosition struct {
	Stream          string
	First, Sequence uint64
}

// SourceOwner 是丢失的上报所属的设备。只有身份通过核对才给出，零值表示认不出设备，缺口影响整个分区。
type SourceOwner struct{ TenantID, DeviceID string }

// SourceReceipt 是在通知代理确认前，已落库或已核实无需处理的原始位置。失败项单独标记缺口。
type SourceReceipt struct {
	Sequence uint64
	Lost     bool
	Owner    SourceOwner
}

// SourceWindow 标识一次窗口求值依赖的来源，唤醒只核对第一次冻结的流尾，不追逐新增业务。
type SourceWindow struct {
	DeviceID string
	// Source 决定需要核对的来源。属性与事件可能同时来自 EVENTS 和遥测日志，状态只来自 EVENTS。
	Source ruleengine.Source
	Input  SourcePosition
	Wake   *Wake
}

// LogCut 是遥测日志的截点。先固定原始日志的末尾，标准化日志越过它之后才能固定帧序号。
// 空指针表示尚未固定，0 表示该来源在到期时没有数据。
type LogCut struct {
	Raw, Frame *uint64
}

// SourceCheck 为窗口结算提供可验证的原始覆盖位置。Target 属于 EVENTS，Log 属于遥测日志。
type SourceCheck struct {
	Target  uint64
	Log     LogCut
	Pending bool
	// GapEnd 是整个分区的缺口界限，接收时刻晚于它的上报都没有丢失。没有缺口时为零值。
	GapEnd time.Time
}

// Coverage 只对有序设备窗口生效，延迟动作、登记与回证不依赖设备流进度。
type Coverage interface {
	VerifyWindow(ctx context.Context, q SourceWindow) (SourceCheck, error)
	RetryWindow(ctx context.Context, w Wake, check SourceCheck, delay time.Duration) error
}

// ErrSourceBacklog 表示依赖的早期物理位置尚未交付，交还本次投递让前序消息继续前进。
var ErrSourceBacklog = errors.New("规则设备输入仍有前序位置待确认")

// ErrSourceSealed 表示来源的登记已封存，解除之前不接受登记。
var ErrSourceSealed = errors.New("规则来源已封存")

// ErrSourceRenewed 表示现有流或登记的流与本副本首次核对时的不同：流被重建，或连到了另一套 NATS。
// 本地保留的投递分不清来自哪一条流，须退出后重新开始。
var ErrSourceRenewed = errors.New("规则来源的流与本副本启动时不同，须重新启动")

// sourceRetry 是等待来源位置的窗口再次结算的间隔。位置通常很快补齐，间隔固定，避免推迟告警。
const sourceRetry = time.Second

type windowPending struct {
	SourceCheck
	cause error
	delay time.Duration
}

func (p *windowPending) Unwrap() error { return p.cause }

func (*windowPending) Error() string { return "窗口所需的设备事件尚未证实完整" }

// loadWindow 读取检查点并核对来源，返回是否继续求值。跨越缺口时把界限写入 st，由内核重新计时。
func (e *Engine) loadWindow(
	ctx context.Context, in Input, b Binding, st *ruleengine.Stimulus,
) (Checkpoint, bool, error) {
	n := windowNode(&b.Definition)
	if n == nil {
		return Checkpoint{}, applicable(in, Checkpoint{}), nil
	}
	// 先核对来源位置，再读状态与设备缺口。位置越过一条丢失的上报时，它的设备缺口已经提交，之后再读一定能看到。
	// 反过来读时，可能只看到位置已经越过，把丢失当成没有上报。
	check, checkErr := SourceCheck{}, error(nil)
	covered := e.Coverage != nil && contiguous(st)
	if covered {
		check, checkErr = e.Coverage.VerifyWindow(ctx, SourceWindow{
			DeviceID: st.Envelope.DeviceID, Source: st.Envelope.Source, Input: in.Position, Wake: in.Wake,
		})
	}
	before, err := e.checkpoint(ctx, in, b, n.ID)
	if err != nil || !applicable(in, before) {
		return Checkpoint{}, false, err
	}
	if covered {
		err = e.cross(ctx, in, st, n.Window.Kind, before, check, checkErr)
	}
	return before, err == nil, err
}

// contiguous 返回本次求值是否依赖设备上报的连续性。首次激活只建立状态，聚合与安全样本自行判断是否完整。
func contiguous(st *ruleengine.Stimulus) bool {
	if st.Kind == ruleengine.Activate {
		return false
	}
	switch st.Envelope.Source {
	case ruleengine.Property, ruleengine.Event, ruleengine.Status:
		return true
	default:
		return false
	}
}

// cross 判断窗口是否跨越缺口，以及前序位置是否已经处理完。
func (e *Engine) cross(
	ctx context.Context, in Input, st *ruleengine.Stimulus, kind ruleengine.Operator,
	before Checkpoint, check SourceCheck, failure error,
) error {
	if failure != nil {
		if in.Wake == nil {
			return failure
		}
		e.Metrics.Blocked(ctx, observe.SourceCheck)
		return &windowPending{
			SourceCheck: SourceCheck{Pending: true, Target: in.Wake.SourceCut}, cause: failure, delay: sourceRetry,
		}
	}
	gap := latest(check.GapEnd, before.GapEnd)
	from := latest(before.Snapshot.ValidFrom, before.Snapshot.ResumedAt)
	if kind == ruleengine.Offline {
		// 离线窗口从断开时刻计时，起点不随缺口移动。
		from = before.Snapshot.Start
	}
	crossed := !gap.IsZero() && !from.After(gap)
	// 重新计时会使原等待作废，它的截点可能属于重建之前的流，不能再等。普通观测仍须等前序处理完，保持同设备的次序。
	if check.Pending && (in.Wake == nil || !crossed) {
		e.Metrics.Blocked(ctx, observe.SourceBacklog)
		if in.Wake == nil {
			return ErrSourceBacklog
		}
		return &windowPending{SourceCheck: check, delay: sourceRetry}
	}
	if !crossed || kind == ruleengine.Offline && in.Wake == nil {
		return nil
	}
	if kind == ruleengine.Offline {
		// 上线事件可能就在丢失的上报中，结算前向 device 核对这次离线是否仍在持续。
		still, err := e.Remote.RecheckOffline(ctx, OfflineSpan{
			TenantID: st.Envelope.TenantID, ProductID: st.Envelope.ProductID, DeviceID: st.Envelope.DeviceID,
			Epoch: before.Snapshot.Epoch,
		})
		if err != nil {
			e.Metrics.Blocked(ctx, observe.SourceCheck)
			return &windowPending{SourceCheck: check, cause: err, delay: recheckDelay(in.Wake.Lease)}
		}
		if still {
			return nil
		}
	}
	st.GapEnd = gap
	return nil
}

// recheckDelay 返回再次向 device 核对离线的间隔，从一秒逐次加倍到一分钟。device 长期落后时，每秒重试会占用同一租户的
// 到期结算。租约代在每次领取时加一，此前等待来源的领取也计入，最多使核对推迟一分钟。
func recheckDelay(lease int64) time.Duration {
	return min(sourceRetry<<min(max(lease-1, 0), 6), time.Minute)
}

func latest(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// countResumed 在提交后统计重新计时的窗口。
func (e *Engine) countResumed(ctx context.Context, items []Decision) {
	for i := range items {
		for _, d := range items[i].After.Diagnostics {
			if n := windowNode(&items[i].Binding.Definition); n != nil && d.Reason == ruleengine.ReasonSourceGap {
				e.Metrics.SourceResumed(ctx, n.Window.Kind)
			}
		}
	}
}
