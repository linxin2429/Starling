package workflow

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

// AlarmCheck 是本轮对账的已处理前缀。Started 为假时尚未固定首次启用的起始界限。
type AlarmCheck struct {
	After   int64
	Started bool
}

// AlarmPage 用原始事件修复缺失前缀，绝不从当前告警实例猜测历史。
type AlarmPage struct {
	Earliest, Last, Through int64
	Changes                 []Input
}

// AlarmStore 分开保存事件接管和实际求值。连续前缀必须与决定同时推进。
type AlarmStore interface {
	AcceptChange(ctx context.Context, in Input) error
	NextChange(ctx context.Context, tenantID string) (Input, bool, error)
	AlarmStarted(ctx context.Context, tenantID string) (bool, error)
	ClaimAlarmCheck(ctx context.Context, tenantID string) (AlarmCheck, bool, error)
	StartAlarm(ctx context.Context, tenantID string, boundary int64) error
	BlockAlarm(ctx context.Context, tenantID string, page AlarmPage) (bool, error)
	SaveAlarmPage(ctx context.Context, tenantID string, page AlarmPage) error
}

// Changes 仅以规则专用服务身份调用告警原事件流水。请求越界时只返回权威边界，不返回明细。
type Changes interface {
	Page(ctx context.Context, tenantID string, after int64) (AlarmPage, error)
}

// AcceptChange 仅登记 alarm_change_seq，不因先收到高修订就跳过低修订的执行。
func (e *Engine) AcceptChange(ctx context.Context, in Input) error {
	if in.AlarmSeq <= 0 || in.Envelope.Source != ruleengine.Alarm || in.Envelope.Revision <= 0 || !validID(in.AlarmID) {
		return invalid("告警回流缺少可信序号或实例")
	}
	if err := validateInput(in); err != nil {
		return err
	}
	return e.Store.AcceptChange(ctx, in)
}

// TickChange 只处理本租户下一个待处置项。无副作用、无候选也需原子推进连续前缀。
func (e *Engine) TickChange(ctx context.Context, tenantID string) (bool, error) {
	in, ok, err := e.Store.NextChange(ctx, tenantID)
	if err != nil || !ok {
		return false, err
	}
	_, err = e.Process(ctx, in)
	return true, err
}

// AlarmStarted 供目录确认起始界限已固定，此前不得激活由告警变化触发的版本。
func (e *Engine) AlarmStarted(ctx context.Context, tenantID string) (bool, error) {
	return e.Store.AlarmStarted(ctx, tenantID)
}

// TickAlarmCheck 用独立轮询固定首次界限并发现尾项丢失。
// 所需历史已清理或权威序号回退时，保留可证前缀并阻断相关触发。
func (e *Engine) TickAlarmCheck(ctx context.Context, tenantID string) (bool, error) {
	check, ok, err := e.Store.ClaimAlarmCheck(ctx, tenantID)
	if err != nil || !ok {
		return false, err
	}
	rpc, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	page, err := e.Changes.Page(rpc, tenantID, check.After)
	if err != nil {
		return true, err
	}
	if page.Earliest < 1 || page.Last < page.Earliest-1 {
		return true, unknown("告警流水边界非法")
	}
	if !check.Started {
		// 起点取当时的权威末号。更早的变化发生时，本租户还没有可联动的规则。
		return true, e.Store.StartAlarm(ctx, tenantID, page.Last)
	}
	if page.Earliest > check.After+1 || page.Last < check.After {
		blocked, err := e.Store.BlockAlarm(ctx, tenantID, page)
		if err == nil && blocked {
			e.Metrics.Blocked(ctx, observe.AlarmHistoryGap)
		}
		return true, err
	}
	if err := validateChanges(tenantID, check.After, page); err != nil {
		return true, err
	}
	return true, e.Store.SaveAlarmPage(ctx, tenantID, page)
}

func validateChanges(tenantID string, after int64, page AlarmPage) error {
	seq := after
	if page.Through > page.Last || page.Through < seq || len(page.Changes) > 256 {
		return unknown("告警流水上界非法")
	}
	for idx := range page.Changes {
		in := page.Changes[idx]
		seq++
		if in.AlarmSeq != seq || in.Envelope.TenantID != tenantID || seq > page.Through {
			return unknown("告警流水序号不连续")
		}
		if err := validateInput(in); err != nil {
			return err
		}
	}
	if seq == after && page.Through > after {
		return unknown("告警流水整页缺失")
	}
	return nil
}

// Receive 只接收可对应原动作的通知回执。具体身份在持久化时对照不可变意图复核。
func (e *Engine) Receive(ctx context.Context, f Feedback) error {
	if !validID(f.TenantID) || !validID(f.ActionID) || !validID(f.MID) || !validID(f.Result.DownstreamID) ||
		f.Result.Revision < 1 || f.Kind != string(ruleengine.Notify) || !validID(f.RouteID) || f.RouteRevision <= 0 {
		return invalid("回执身份不完整")
	}
	return e.Store.Receive(ctx, f)
}
