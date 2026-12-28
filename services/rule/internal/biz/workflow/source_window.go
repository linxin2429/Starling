package workflow

import (
	"context"
	"errors"
	"time"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

// SourcePosition 取自实际投递的 EVENTS 位置；同批连续成功的前序下界只在当前调用栈有效。
type SourcePosition struct {
	Stream          string
	First, Sequence uint64
}

// SourceReceipt 是在通知代理确认前，已落库或已核实无需处理的原始位置。失败项单独标记缺口。
type SourceReceipt struct {
	Sequence uint64
	Lost     bool
}

// SourceWindow 标识当前连续状态段，唤醒只核对第一次冻结的流尾，不追逐新增业务。
type SourceWindow struct {
	DeviceID  string
	ValidFrom time.Time
	Input     SourcePosition
	Wake      *Wake
}

// SourceCheck 为窗口结算提供可验证的原始覆盖位置。
type SourceCheck struct {
	Target        uint64
	Pending, Lost bool
}

// Coverage 只对有序设备窗口生效，延迟动作、登记与回证不依赖设备流进度。
type Coverage interface {
	VerifyWindow(ctx context.Context, q SourceWindow) (SourceCheck, error)
	RetryWindow(ctx context.Context, w Wake, check SourceCheck) error
}

// ErrSourceBacklog 表示依赖的早期物理位置尚未交付，交还本次投递让前序消息继续前进。
var ErrSourceBacklog = errors.New("规则设备输入仍有前序位置待确认")

type windowPending struct {
	SourceCheck
	cause error
}

func (p *windowPending) Unwrap() error { return p.cause }

func (*windowPending) Error() string { return "窗口所需的设备事件尚未证实完整" }

func (e *Engine) ready(ctx context.Context, in Input, st ruleengine.Stimulus, before Checkpoint) (bool, error) {
	if e.Coverage == nil || st.Kind == ruleengine.Activate || before.Snapshot.Key.NodeID == "" {
		return true, nil
	}
	switch st.Envelope.Source {
	case ruleengine.Property, ruleengine.Event, ruleengine.Status:
	default:
		return true, nil
	}
	check, err := e.Coverage.VerifyWindow(ctx, SourceWindow{
		DeviceID: st.Envelope.DeviceID, ValidFrom: before.Snapshot.ValidFrom, Input: in.Position, Wake: in.Wake,
	})
	if err != nil {
		if in.Wake != nil {
			e.Metrics.Blocked(ctx, "SOURCE_CHECK")
			return false, &windowPending{SourceCheck: SourceCheck{Pending: true, Target: in.Wake.SourceCut}, cause: err}
		}
		return false, err
	}
	if !check.Lost && !check.Pending {
		return true, nil
	}
	if check.Lost {
		e.Metrics.Blocked(ctx, "SOURCE_GAP")
	} else {
		e.Metrics.Blocked(ctx, "SOURCE_BACKLOG")
	}
	if in.Wake != nil {
		return false, &windowPending{SourceCheck: check}
	}
	// 已丢失的历史不能由更新的样本补证。冻结这个状态段，其他无关绑定仍按原输入处理。
	if check.Lost {
		return false, nil
	}
	return false, ErrSourceBacklog
}
