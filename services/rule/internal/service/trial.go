package service

import (
	"context"
	"fmt"
	"strings"

	"buf.build/go/protovalidate"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/service/engine"
)

// TestRule 在管理边界校验绑定与样例，再启动隔离的虚拟时钟和动作记录器。
func (s *Service) TestRule(ctx context.Context, in *rulev1.TestRuleRequest) (*rulev1.TestRuleResponse, error) {
	p, err := s.publication(ctx, in, "TEST")
	if err != nil {
		return nil, err
	}
	sim, err := s.trial(ctx, p.Actor, in.Samples, in.SimulationInputs)
	if err != nil {
		return nil, err
	}
	got, err := s.Catalog.Test(ctx, p, sim)
	if err != nil {
		return nil, err
	}
	out := &rulev1.TestRuleResponse{Result: engine.Result(got)}
	if err := fitResults(out.Result); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Service) trial(ctx context.Context, a catalog.Actor,
	samples []*rulev1.RuleSample, in *rulev1.RuleSimulationInputs,
) (re.Simulation, error) {
	if err := s.admit(ctx, a, "trial"); err != nil {
		return re.Simulation{}, err
	}
	sim, err := engine.Simulation(samples, in)
	if err != nil {
		return re.Simulation{}, errorx.InvalidField("samples", "样例、初态或回执不合法")
	}
	return sim, nil
}

// CompareRuleVersions 双方独立使用同一次授权后的样例和依赖，候选版本缺省时使用草稿。
func (s *Service) CompareRuleVersions(ctx context.Context,
	in *rulev1.CompareRuleVersionsRequest,
) (*rulev1.CompareRuleVersionsResponse, error) {
	ch, err := s.edit(ctx, in)
	if err != nil {
		return nil, err
	}
	rule, err := root(in.Name, "rules")
	if err != nil {
		return nil, err
	}
	baseline, err := inRule(in.Baseline, rule, "versions")
	if err != nil {
		return nil, err
	}
	var candidate string
	if in.Candidate != "" {
		candidate, err = inRule(in.Candidate, rule, "versions")
		if err != nil {
			return nil, err
		}
	}
	sim, err := s.trial(ctx, ch.Actor, in.Samples, in.SimulationInputs)
	if err != nil {
		return nil, err
	}
	a, b, err := s.Catalog.Compare(ctx, ch, rule, baseline, candidate, sim)
	if err != nil {
		return nil, err
	}
	out := &rulev1.CompareRuleVersionsResponse{Baseline: engine.Result(a), Candidate: engine.Result(b)}
	if err := fitResults(out.Baseline, out.Candidate); err != nil {
		return nil, err
	}
	out.FirstDifference = firstDifference(out)
	return out, nil
}

// TestRuleScript 仅把本次请求携带的草稿交给独立脚本池。读取和修改权限分别校验。
func (s *Service) TestRuleScript(ctx context.Context,
	in *rulev1.TestRuleScriptRequest,
) (*rulev1.TestRuleScriptResponse, error) {
	ch, err := s.edit(ctx, in)
	if err != nil {
		return nil, err
	}
	if s.Auth == nil {
		return nil, catalog.ErrDenied
	}
	p, _ := principal.From(ctx)
	if err := s.Auth.Authorize(ctx, p, "rule:rule:update"); err != nil {
		return nil, err
	}
	id, err := root(in.Name, "rules")
	if err != nil {
		return nil, err
	}
	if err := s.admit(ctx, ch.Actor, "trial"); err != nil {
		return nil, err
	}
	script := in.Script
	if script == nil || script.Source == "" || protovalidate.Validate(in) != nil ||
		!scriptProjection([]byte(in.InputJson)) {
		return nil, errorx.InvalidField("script", "需要单次草稿源码、节点名和有界样例")
	}
	draft := catalog.Script{NodeID: script.NodeId, Source: script.Source}
	data, reason, err := s.Catalog.TestScript(ctx, ch, id, draft, []byte(in.InputJson))
	if err != nil {
		return nil, err
	}
	if reason != "" {
		return &rulev1.TestRuleScriptResponse{Reason: reason}, nil
	}
	if !scriptProjection(data) {
		return &rulev1.TestRuleScriptResponse{Reason: "OUTPUT_INVALID"}, nil
	}
	return &rulev1.TestRuleScriptResponse{OutputJson: string(data)}, nil
}

func scriptProjection(data []byte) bool {
	fields, err := workflow.ParseObject(data)
	if err != nil || len(fields) > 32 {
		return false
	}
	for key := range fields {
		if !re.ValidProjectionName(key) {
			return false
		}
	}
	return true
}

func firstDifference(out *rulev1.CompareRuleVersionsResponse) string {
	n := int(out.Baseline.FirstDifference)
	if n <= 0 || out.Baseline.FirstDifference != out.Candidate.FirstDifference {
		return ""
	}
	a, b := out.Baseline, out.Candidate
	// 节点轨迹先比较，只有两版轨迹完全相等时才对齐待办。
	if n > len(a.Trace) && n <= len(b.Trace) || n > len(a.Trace)+len(a.Pending) {
		a = b
	}
	if n > len(a.Trace)+len(a.Pending) {
		return ""
	}
	r := trialRecord(a, n-1)
	if r.Kind == "UNPROCESSED" {
		return ""
	}
	name := fmt.Sprintf("%d/%s", n, r.Kind)
	if len(r.Path) > 512 {
		return name
	}
	return strings.TrimSuffix(name+"/"+r.Path, "/")
}

func trialRecord(r *rulev1.RuleSimulationResult, i int) *rulev1.RuleTrace {
	if i < len(r.Trace) {
		return r.Trace[i]
	}
	return r.Pending[i-len(r.Trace)]
}

// 每次调用共用 1 MiB。逐轮保留两边同序号的证据，为状态、首个分歧和未处理标记预留空间。
// REST 和二进制消息取较大值，防止转码后的资源名、时间戳及摘要越界。
func fitResults(results ...*rulev1.RuleSimulationResult) error {
	left := (1 << 20) - 4096
	counts := make([]int, len(results))
	for {
		more := false
		for j, r := range results {
			i := counts[j]
			if i >= len(r.Trace)+len(r.Pending) {
				continue
			}
			more = true
			record := trialRecord(r, i)
			data, err := protojson.Marshal(record)
			if err != nil {
				return catalog.ErrIncomplete
			}
			n := max(len(data)+1, proto.Size(record)+6)
			if n > left {
				for k, part := range results {
					truncateResult(part, counts[k])
				}
				return nil
			}
			left -= n
			counts[j]++
		}
		if !more {
			return nil
		}
	}
}

func truncateResult(r *rulev1.RuleSimulationResult, n int) {
	if n >= len(r.Trace)+len(r.Pending) {
		return
	}
	r.Status, r.Reason = "TRUNCATED", "OUTPUT_BYTES"
	if int(r.FirstDifference) > n {
		r.FirstDifference = 0
	}
	var next *rulev1.RuleTrace
	if n < len(r.Trace) {
		next = r.Trace[n]
		r.Trace, r.Pending = r.Trace[:n], nil
	} else {
		n -= len(r.Trace)
		next = r.Pending[n]
		r.Pending = r.Pending[:n]
	}
	point := &rulev1.RuleTrace{
		EventTime: next.EventTime, Ordinal: next.Ordinal, Object: next.Object,
		Kind: "UNPROCESSED", Reason: r.Reason,
	}
	if len(next.Path) <= 256 {
		point.Path = next.Path
	}
	r.Trace = append(r.Trace, point)
}
