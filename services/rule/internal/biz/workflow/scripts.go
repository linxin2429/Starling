package workflow

import (
	"context"
	"errors"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

// ScriptReply 逐条隔离转换结果和传输错误，未通过契约的输出不会触发后继。
type ScriptReply struct {
	Result Result
	Err    error
}

type scriptBatcher interface {
	IssueScripts(ctx context.Context, actions []Action) ([]ScriptReply, error)
}

type scriptKey struct{ tenant, rule, version, node, digest string }

func (a *Action) scriptKey() scriptKey {
	d := &a.Dispatch
	return scriptKey{d.TenantID, d.RuleID, d.VersionID, d.NodeID, a.Intent.Method}
}

type scriptWork struct {
	execution Execution
	until     time.Time
	err       error
}

// DeliverScripts 只合并已取得独立授权的相同版本脚本。调用方已经为每个工作项保留一个并发槽。
func (e *Engine) DeliverScripts(ctx context.Context, actions []Action) error {
	if len(actions) == 0 {
		return nil
	}
	if len(actions) > 16 {
		return invalid("脚本批次超限")
	}
	for i := range actions {
		if actions[i].Intent.Kind != ruleengine.Script {
			return invalid("脚本批次混入其他动作")
		}
	}
	remote, ok := e.Remote.(scriptBatcher)
	if !ok {
		return unknown("缺少规则脚本批处理客户端")
	}
	work := make([]scriptWork, len(actions))
	var prepare errgroup.Group
	for i := range actions {
		prepare.Go(func() error {
			work[i] = e.prepareScript(ctx, actions[i])
			return work[i].err
		})
	}
	err := prepare.Wait()
	groups := map[scriptKey][]int{}
	for i := range work {
		if work[i].until.IsZero() {
			continue
		}
		k := actions[i].scriptKey()
		groups[k] = append(groups[k], i)
	}
	var issue errgroup.Group
	for _, group := range groups {
		issue.Go(func() error { return e.issueScriptBatch(ctx, remote, actions, work, group) })
	}
	return errors.Join(err, issue.Wait())
}

func (e *Engine) prepareScript(ctx context.Context, a Action) scriptWork {
	x, ready, err := e.loadAction(ctx, a)
	if !ready || err != nil {
		return scriptWork{err: err}
	}
	until, err := e.authorize(ctx, a, false)
	if err == nil {
		err = e.arm(ctx, a, until)
	}
	if err != nil {
		return scriptWork{err: e.dispatchError(ctx, a, x, err)}
	}
	return scriptWork{execution: x, until: until}
}

func (e *Engine) issueScriptBatch(ctx context.Context, remote scriptBatcher, actions []Action,
	work []scriptWork, indices []int,
) error {
	var active []Action
	var owners, stale []int
	now := e.Clock.Now()
	for _, idx := range indices {
		if !now.Before(work[idx].until) {
			stale = append(stale, idx)
			continue
		}
		active = append(active, actions[idx])
		owners = append(owners, idx)
	}
	// 最后一次核对许可与调用之间不做其他数据库操作，失效项稍后独立释放。
	var replies []ScriptReply
	var err error
	if len(active) > 0 {
		replies, err = remote.IssueScripts(ctx, active)
	}
	var out error
	for _, idx := range stale {
		out = errors.Join(out, e.deferError(ctx, actions[idx], unknown("脚本派发许可已过期")))
	}
	if err == nil && len(replies) != len(active) {
		err = unknown("脚本批次结果数量不符")
	}
	for i, idx := range owners {
		a, x := active[i], work[idx].execution
		switch {
		case err != nil:
			out = errors.Join(out, e.dispatchError(ctx, a, x, err))
		case replies[i].Err != nil:
			out = errors.Join(out, e.dispatchError(ctx, a, x, replies[i].Err))
		default:
			r := replies[i].Result
			e.Metrics.Attempt(ctx, a.View.Kind, r.Status)
			out = errors.Join(out, e.advance(ctx, a, x, r))
		}
	}
	return out
}
