package scriptclient

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"regexp"
	"unicode/utf8"

	"github.com/google/uuid"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
)

// RuleScriptRef 引用同一规则的不可变发布版本及节点，既不接受产品脚本引用，也不按最新版本补齐缺项。
type RuleScriptRef struct {
	TenantID, RuleID, VersionID uuid.UUID
	NodeID, SourceSHA256        string
}

func (r RuleScriptRef) proto() *scriptv1.RuleScriptRef {
	return &scriptv1.RuleScriptRef{
		TenantId: r.TenantID.String(), RuleId: r.RuleID.String(), VersionId: r.VersionID.String(),
		NodeId: r.NodeID, SourceSha256: r.SourceSHA256,
	}
}

var (
	ruleNode   = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)
	ruleDigest = regexp.MustCompile(`^[a-f0-9]{64}$`)
)

func (ref ScriptRef) validFor(op method) bool {
	if ref.TenantID == uuid.Nil {
		return false
	}
	r := ref.rule
	if op != transformRule {
		return r == (RuleScriptRef{}) && ref.ProductID != uuid.Nil && ref.Version > 0
	}
	return ref.ProductID == uuid.Nil && ref.Version == 0 && r.TenantID == ref.TenantID &&
		r.RuleID != uuid.Nil && r.VersionID != uuid.Nil && ruleNode.MatchString(r.NodeID) &&
		ruleDigest.MatchString(r.SourceSHA256)
}

// TransformRule 在独立规则池执行已冻结的一批转换。requestID 为可选 UUIDv4，结果与输入同序。
// 即使返回错误，仍须检查每项的 Err 和 Status。只可采用 STATUS_OK 的输出。
func (c *Client) TransformRule(ctx context.Context, ref RuleScriptRef, requestID uuid.UUID,
	in []Input,
) ([]Output, error) {
	if len(in) > maxItems || batchSize(in) != len(in) || !valid(in, transformRule) ||
		(requestID != uuid.Nil && (requestID.Version() != 4 || requestID.Variant() != uuid.RFC4122)) {
		return nil, ErrInvalidArgument
	}
	for _, item := range in {
		if item.Topic != "" {
			return nil, ErrInvalidArgument
		}
	}
	return c.runBatches(ctx, ScriptRef{TenantID: ref.TenantID, rule: ref}, in, transformRule, requestID)
}

func validRuleOutputs(items []*scriptv1.ScriptOutput, draft bool) bool {
	for _, item := range items {
		data := jsontext.Value(item.GetData())
		if len(item.GetErrorMessage()) > 256 || !utf8.ValidString(item.GetErrorMessage()) {
			return false
		}
		switch item.GetStatus() {
		case scriptv1.ScriptOutput_STATUS_OK:
			if item.GetErrorMessage() != "" || len(data) > 256<<10 ||
				(data.Kind() != '{' && data.Kind() != '[') || !data.IsValid() {
				return false
			}
			continue
		case scriptv1.ScriptOutput_STATUS_COMPILE_ERROR:
			if !draft {
				return false
			}
		case scriptv1.ScriptOutput_STATUS_EXCEPTION, scriptv1.ScriptOutput_STATUS_TIMEOUT,
			scriptv1.ScriptOutput_STATUS_OUTPUT_INVALID, scriptv1.ScriptOutput_STATUS_OUTPUT_TOO_LARGE:
		default:
			return false
		}
		if len(data) != 0 {
			return false
		}
	}
	return true
}

func validRuleDraft(tenantID, ruleID uuid.UUID, nodeID, source string, in Input) bool {
	return tenantID != uuid.Nil && ruleID != uuid.Nil && ruleNode.MatchString(nodeID) &&
		source != "" && len(source) <= 128<<10 && utf8.ValidString(source) && in.Topic == "" &&
		valid([]Input{in}, transformRule)
}

// RunDraftRuleScript 只在规则池运行单条显式样例。草稿不复用已发布版本的熔断和缓存。
func (c *Client) RunDraftRuleScript(ctx context.Context, tenantID, ruleID uuid.UUID, nodeID, source string,
	in Input,
) (DraftResult, error) {
	name := c.Pool(tenantID)
	if !IsRulePool(name) || !validRuleDraft(tenantID, ruleID, nodeID, source, in) {
		return DraftResult{}, ErrInvalidArgument
	}
	if err := ctx.Err(); err != nil {
		return DraftResult{}, rejection(name, unsent(err)).err
	}
	p := c.pools[name]
	done, err := p.breaker.allow()
	if err != nil || c.closed.Load() {
		return DraftResult{}, rejection(name, ErrPoolUnavailable).err
	}
	ctx, cancel := context.WithTimeout(asService(ctx), c.draftTimeout)
	defer cancel()
	events := &progress{}
	ctx = context.WithValue(ctx, progressKey{}, events)
	res, err := p.rpc.RunDraftRuleScript(ctx, &scriptv1.RunDraftRuleScriptRequest{
		TenantId: tenantID.String(), RuleId: ruleID.String(), NodeId: nodeID, Source: source, Input: in.proto(),
	})
	var r result
	switch {
	case c.closed.Load() && err != nil:
		r = rejection(name, ErrPoolUnavailable)
	case err != nil:
		r = classify(ctx, events, name, err, true)
	case res.GetOutput().GetId() != in.ID, !validRuleOutputs([]*scriptv1.ScriptOutput{res.GetOutput()}, true),
		!res.GetDuration().IsValid(), res.GetDuration().AsDuration() < 0:
		r = fault(name, errors.New("scriptclient: 规则草稿结果无效"))
	}
	r.report(done)
	if r.err != nil {
		return DraftResult{}, r.err
	}
	return DraftResult{Output: convert(res.GetOutput(), true), Duration: res.GetDuration().AsDuration()}, nil
}
