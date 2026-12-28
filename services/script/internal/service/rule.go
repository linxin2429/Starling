package service

import (
	"context"
	"encoding/hex"
	"encoding/json/jsontext"
	"regexp"
	"unicode/utf8"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/script/internal/biz"
)

var nodePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)

func ruleKey(ref *scriptv1.RuleScriptRef, draft bool) (biz.Key, error) {
	var k biz.Key
	var err error
	if k.TenantID, err = uuid.Parse(ref.GetTenantId()); err != nil || k.TenantID == uuid.Nil {
		return k, errorx.InvalidField("tenant_id", "租户 ID 无效")
	}
	if k.RuleID, err = uuid.Parse(ref.GetRuleId()); err != nil || k.RuleID == uuid.Nil {
		return k, errorx.InvalidField("rule_id", "规则 ID 无效")
	}
	k.NodeID = ref.GetNodeId()
	if !nodePattern.MatchString(k.NodeID) {
		return k, errorx.InvalidField("node_id", "节点标识无效")
	}
	if draft {
		return k, nil
	}
	if k.VersionID, err = uuid.Parse(ref.GetVersionId()); err != nil || k.VersionID == uuid.Nil {
		return k, errorx.InvalidField("version_id", "发布版本 ID 无效")
	}
	src := ref.GetSourceSha256()
	if len(src) != 64 {
		return k, errorx.InvalidField("source_sha256", "源码摘要长度无效")
	}
	_, err = hex.Decode(k.SourceSHA256[:], []byte(src))
	if err != nil || hex.EncodeToString(k.SourceSHA256[:]) != src ||
		k.SourceSHA256 == [32]byte{} {
		return k, errorx.InvalidField("source_sha256", "源码摘要无效")
	}
	return k, nil
}

// BatchTransformRule 仅执行引用完整的已发布规则节点。格式错误的输入保留原位置，不执行脚本。
func (s *Internal) BatchTransformRule(ctx context.Context, req *scriptv1.BatchTransformRuleRequest,
) (*scriptv1.BatchTransformRuleResponse, error) {
	b := biz.Batch{Started: s.clk.Now(), Function: biz.RuleTransform, Bytes: proto.Size(req)}
	k, err := ruleKey(req.GetScript(), false)
	if err != nil {
		return nil, err
	}
	b.Key = k
	items := req.GetInputs()
	if len(items) == 0 || len(items) > biz.MaxRuleItems {
		return nil, biz.ErrInvalidInput
	}
	if req.GetRequestId() != "" {
		id, err := uuid.Parse(req.GetRequestId())
		if err != nil || id.Version() != 4 || id.Variant() != uuid.RFC4122 {
			return nil, errorx.InvalidField("request_id", "需要 UUIDv4")
		}
	}
	out, positions, err := collectRuleInputs(&b, items)
	if err != nil {
		return nil, err
	}
	if len(positions) > 0 {
		results, err := s.execute(ctx, b)
		if err != nil {
			return nil, err
		}
		if len(results) != len(positions) {
			return nil, biz.ErrUnavailable
		}
		for i, pos := range positions {
			out[pos] = ruleOutput(items[pos].GetId(), results[i])
		}
	}
	return &scriptv1.BatchTransformRuleResponse{Outputs: out}, nil
}

func collectRuleInputs(b *biz.Batch, items []*scriptv1.ScriptInput) ([]*scriptv1.ScriptOutput, []int, error) {
	out := make([]*scriptv1.ScriptOutput, len(items))
	positions := make([]int, 0, len(items))
	seen := make(map[string]bool, len(items))
	total := 0
	for i, item := range items {
		id := item.GetId()
		data := jsontext.Value(item.GetData())
		total += len(data)
		if id == "" || seen[id] || item.GetTopic() != "" || len(data) > biz.MaxPayload || total > biz.MaxRuleInput {
			return nil, nil, biz.ErrInvalidInput
		}
		seen[id] = true
		if data.Kind() != '{' || !data.IsValid() {
			out[i] = badInput(id)
			continue
		}
		b.Inputs = append(b.Inputs, biz.Input{ID: id, Data: data})
		positions = append(positions, i)
	}
	return out, positions, nil
}

func badInput(id string) *scriptv1.ScriptOutput {
	return &scriptv1.ScriptOutput{Id: id, Status: scriptv1.ScriptOutput_STATUS_EXCEPTION, ErrorMessage: "输入必须是 JSON 对象"}
}

func ruleOutput(id string, r biz.Result) *scriptv1.ScriptOutput {
	if r.Status == biz.OK {
		raw := jsontext.Value(r.Data)
		if len(raw) > biz.MaxPayload || (raw.Kind() != '{' && raw.Kind() != '[') || !raw.IsValid() {
			return &scriptv1.ScriptOutput{
				Id: id, Status: scriptv1.ScriptOutput_STATUS_OUTPUT_INVALID,
				ErrorMessage: "输出必须是 JSON 对象或数组",
			}
		}
	} else {
		r.Data = nil
	}
	return output(id, r)
}

// RunDraftRuleScript 运行一条未发布规则样例，不向规则服务回源，不使用已发布版本的缓存和熔断状态。
func (s *Internal) RunDraftRuleScript(ctx context.Context, req *scriptv1.RunDraftRuleScriptRequest,
) (*scriptv1.RunDraftRuleScriptResponse, error) {
	b := biz.Batch{
		Started: s.clk.Now(), Function: biz.RuleTransform, Bytes: proto.Size(req),
		Draft: &biz.Source{Code: req.GetSource()},
	}
	k, err := ruleKey(&scriptv1.RuleScriptRef{
		TenantId: req.GetTenantId(), RuleId: req.GetRuleId(),
		NodeId: req.GetNodeId(),
	}, true)
	if err != nil {
		return nil, err
	}
	b.Key = k
	if b.Draft.Code == "" || len(b.Draft.Code) > biz.MaxSource || !utf8.ValidString(b.Draft.Code) {
		return nil, errorx.InvalidField("source", "源码应为不超过 128 KiB 的非空 UTF-8 字符串")
	}
	out, positions, err := collectRuleInputs(&b, []*scriptv1.ScriptInput{req.GetInput()})
	if err != nil {
		return nil, err
	}
	if len(positions) == 0 {
		return &scriptv1.RunDraftRuleScriptResponse{Output: out[0], Duration: durationpb.New(0)}, nil
	}
	results, err := s.execute(ctx, b)
	if err != nil {
		return nil, err
	}
	if len(results) != 1 {
		return nil, biz.ErrUnavailable
	}
	return &scriptv1.RunDraftRuleScriptResponse{
		Output:   ruleOutput(b.Inputs[0].ID, results[0]),
		Duration: durationpb.New(results[0].Duration),
	}, nil
}
