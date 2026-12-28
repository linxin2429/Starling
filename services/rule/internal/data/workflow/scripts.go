package workflow

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/pkg/scriptclient"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func scriptRef(a *wf.Action) (scriptclient.RuleScriptRef, error) {
	d := &a.Dispatch
	var ref scriptclient.RuleScriptRef
	var err error
	if ref.TenantID, err = idgen.Parse(d.TenantID); err != nil {
		return ref, err
	}
	if ref.RuleID, err = idgen.Parse(d.RuleID); err != nil {
		return ref, err
	}
	if ref.VersionID, err = idgen.Parse(d.VersionID); err != nil {
		return ref, err
	}
	ref.NodeID, ref.SourceSHA256 = d.NodeID, a.Intent.Method
	return ref, nil
}

func scriptInputs(actions []wf.Action, ref scriptclient.RuleScriptRef) ([]scriptclient.Input, time.Time, error) {
	deadline := actions[0].Dispatch.Deadline
	inputs := make([]scriptclient.Input, len(actions))
	seen := make(map[string]bool, len(actions))
	for i := range actions {
		a := &actions[i]
		actual, err := scriptRef(a)
		id := a.Dispatch.ActionID
		if err != nil || actual != ref || a.Intent.Kind != ruleengine.Script ||
			id == "" || seen[id] || a.View.ID != id {
			return nil, time.Time{}, corrupt()
		}
		seen[id] = true
		if t := a.Dispatch.Deadline; t.Before(deadline) {
			deadline = t
		}
		inputs[i] = scriptclient.Input{ID: id, Data: a.Dispatch.Payload}
	}
	return inputs, deadline, nil
}

// IssueScripts 以整批最早的业务截止限制调用。校验顺序和关联 ID 后保留逐项结果。
func (r *Remote) IssueScripts(ctx context.Context, actions []wf.Action) ([]wf.ScriptReply, error) {
	if len(actions) == 0 || len(actions) > 16 || r.Script == nil {
		return nil, corrupt()
	}
	ref, err := scriptRef(&actions[0])
	if err != nil {
		return nil, err
	}
	in, deadline, err := scriptInputs(actions, ref)
	if err != nil {
		return nil, err
	}
	request := uuid.Nil
	if len(actions) == 1 {
		request, err = idgen.Parse(actions[0].Dispatch.RequestID)
		if err != nil {
			return nil, err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, min(2*time.Second, deadline.Sub(r.Clock.Now())))
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	items, err := r.Script.TransformRule(ctx, ref, request, in)
	if len(items) != len(in) {
		if err != nil {
			return nil, err
		}
		return nil, corrupt()
	}
	out := make([]wf.ScriptReply, len(items))
	for i := range items {
		if items[i].ID != in[i].ID {
			return nil, corrupt()
		}
		out[i].Result, out[i].Err = r.scriptResult(items[i])
	}
	return out, nil
}

// 成功分支只在旧动作修订 CAS 与后继意图同一事务内保存首份类型化输出。
// 复用密封材料及其保留期，清理时转换输入、结果和摘要一并缩减。
func (s *Store) sealTransform(ctx context.Context, tr *wf.Transition) (sealed, error) {
	a := &tr.Original
	if a.Intent.Kind != ruleengine.Script || tr.Observation.Status != wf.Succeeded ||
		!tr.ValidatedTransform {
		return sealed{}, nil
	}
	result, err := wf.MarshalValues(tr.Observation.Outputs)
	if err != nil {
		return sealed{}, err
	}
	sum := sha256.Sum256(result)
	a.TransformResult, a.TransformDigest = result, sum[:]
	data, err := encode(a)
	if err != nil {
		return sealed{}, err
	}
	return s.seal(ctx, aad(a.Dispatch.TenantID, "rule_action", "material", a.View.ID), data)
}
