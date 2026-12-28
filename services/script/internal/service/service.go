// Package service 将内部 gRPC 契约转换为脚本执行请求，返回与输入同序的执行结果。
package service

import (
	"context"
	"encoding/json/jsontext"
	"fmt"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/script/internal/biz"
)

// Executor 接收经过校验的单租户请求。
type Executor interface {
	Execute(context.Context, biz.Batch) ([]biz.Result, error)
}

// Internal 只供平台服务经白名单调用。
type Internal struct {
	scriptv1.UnimplementedInternalServiceServer
	clk  clock.Clock
	exec Executor
}

// New 绑定服务时钟与批执行用例。
func New(clk clock.Clock, exec Executor) *Internal {
	return &Internal{clk: clk, exec: exec}
}

// RegisterMessages 登记脚本领域的英文模板。中文默认消息来自领域哨兵。
func RegisterMessages(c *errorx.Catalog) {
	c.Register(errorx.LangEnUS, map[string]string{
		biz.ErrScriptNotFound.Reason(): "Script version {version} is not found or not published",
		biz.ErrCompileFailed.Reason():  "Script version {version} cannot be compiled",
		biz.ErrCircuitOpen.Reason():    "Script version {version} is temporarily isolated after repeated failures",
		biz.ErrTenantBusy.Reason():     "Too many concurrent script executions for the tenant; retry later",
	})
}

// DecodeRaw 把透传上行报文转换成 JSON。
func (s *Internal) DecodeRaw(ctx context.Context, req *scriptv1.DecodeRawRequest) (*scriptv1.DecodeRawResponse, error) {
	out, err := s.published(ctx, req, biz.Decode)
	if err != nil {
		return nil, err
	}
	return &scriptv1.DecodeRawResponse{Outputs: out}, nil
}

// EncodeRaw 把标准 JSON 报文转换成设备字节流。
func (s *Internal) EncodeRaw(ctx context.Context, req *scriptv1.EncodeRawRequest) (*scriptv1.EncodeRawResponse, error) {
	out, err := s.published(ctx, req, biz.Encode)
	if err != nil {
		return nil, err
	}
	return &scriptv1.EncodeRawResponse{Outputs: out}, nil
}

// TransformPayload 转换自定义主题的报文。
func (s *Internal) TransformPayload(ctx context.Context, req *scriptv1.TransformPayloadRequest,
) (*scriptv1.TransformPayloadResponse, error) {
	out, err := s.published(ctx, req, biz.Transform)
	if err != nil {
		return nil, err
	}
	return &scriptv1.TransformPayloadResponse{Outputs: out}, nil
}

type publishedRequest interface {
	proto.Message
	GetScript() *scriptv1.ScriptRef
	GetInputs() []*scriptv1.ScriptInput
}

func (s *Internal) published(ctx context.Context, req publishedRequest, fn biz.Function,
) ([]*scriptv1.ScriptOutput, error) {
	b := biz.Batch{Function: fn, Started: s.clk.Now(), Bytes: proto.Size(req)}
	ref := req.GetScript()
	k, err := key(ref.GetTenantId(), ref.GetProductId(), "script.")
	if err != nil {
		return nil, err
	}
	k.Version = ref.GetVersion()
	b.Key = k
	b.Inputs = make([]biz.Input, len(req.GetInputs()))
	seen := make(map[string]struct{}, len(b.Inputs))
	for i, in := range req.GetInputs() {
		if _, ok := seen[in.GetId()]; ok {
			return nil, errorx.InvalidField(fmt.Sprintf("inputs[%d].id", i), "批内的输入 ID 不能重复")
		}
		seen[in.GetId()] = struct{}{}
		v, err := input(in, fn, fmt.Sprintf("inputs[%d]", i))
		if err != nil {
			return nil, err
		}
		b.Inputs[i] = v
	}
	res, err := s.execute(ctx, b)
	if err != nil {
		return nil, err
	}
	out := make([]*scriptv1.ScriptOutput, len(res))
	for i, r := range res {
		out[i] = output(b.Inputs[i].ID, r)
	}
	return out, nil
}

// RunDraftScript 编译并试运行一次草稿，入口清单不受所选函数的执行结果影响。
func (s *Internal) RunDraftScript(ctx context.Context, req *scriptv1.RunDraftScriptRequest,
) (*scriptv1.RunDraftScriptResponse, error) {
	b := biz.Batch{Started: s.clk.Now(), Bytes: proto.Size(req), Draft: &biz.Source{Code: req.GetSource()}}
	k, err := key(req.GetTenantId(), req.GetProductId(), "")
	if err != nil {
		return nil, err
	}
	b.Key = k
	switch req.GetScriptFunction() {
	case scriptv1.RunDraftScriptRequest_FUNCTION_RAW_TO_PROTOCOL:
		b.Function = biz.Decode
	case scriptv1.RunDraftScriptRequest_FUNCTION_PROTOCOL_TO_RAW:
		b.Function = biz.Encode
	case scriptv1.RunDraftScriptRequest_FUNCTION_TRANSFORM_PAYLOAD:
		b.Function = biz.Transform
	default:
		return nil, errorx.InvalidField("script_function", "必须指定有效的入口函数")
	}
	in, err := input(req.GetInput(), b.Function, "input")
	if err != nil {
		return nil, err
	}
	b.Inputs = []biz.Input{in}
	results, err := s.execute(ctx, b)
	if err != nil {
		return nil, err
	}
	r := results[0]
	out := &scriptv1.RunDraftScriptResponse{Output: output(in.ID, r), Duration: durationpb.New(r.Duration)}
	for _, fn := range r.Implemented {
		out.ImplementedFunctions = append(out.ImplementedFunctions, scriptv1.RunDraftScriptRequest_Function(fn))
	}
	return out, nil
}

func key(tenant, product, prefix string) (biz.Key, error) {
	t, err := uuid.Parse(tenant)
	if err != nil || t == uuid.Nil {
		return biz.Key{}, errorx.InvalidField(prefix+"tenant_id", "必须指定有效的租户 ID")
	}
	p, err := uuid.Parse(product)
	if err != nil || p == uuid.Nil {
		return biz.Key{}, errorx.InvalidField(prefix+"product_id", "必须指定有效的产品 ID")
	}
	return biz.Key{TenantID: t, ProductID: p}, nil
}

func input(in *scriptv1.ScriptInput, fn biz.Function, field string) (biz.Input, error) {
	v := biz.Input{ID: in.GetId(), Data: in.GetData()}
	switch fn {
	case biz.Decode:
		return v, nil
	case biz.RuleTransform:
		return biz.Input{}, biz.ErrInvalidInput
	case biz.Encode:
		raw := jsontext.Value(v.Data)
		if raw.Kind() != '{' || !raw.IsValid() {
			return biz.Input{}, errorx.InvalidField(field+".data", "编码输入必须是合法的 UTF-8 JSON 对象")
		}
	case biz.Transform:
		if in.GetTopic() == "" {
			return biz.Input{}, errorx.InvalidField(field+".topic", "转换自定义报文必须指定主题")
		}
		v.Topic = in.GetTopic()
	}
	return v, nil
}

func output(id string, r biz.Result) *scriptv1.ScriptOutput {
	return &scriptv1.ScriptOutput{
		Id: id, Status: scriptv1.ScriptOutput_Status(r.Status), Data: r.Data, ErrorMessage: r.Message,
	}
}

func (s *Internal) execute(ctx context.Context, b biz.Batch) ([]biz.Result, error) {
	ctx, span := otel.Tracer("script").Start(ctx, "script.Execute")
	defer span.End()
	span.SetAttributes(
		attribute.String("iot.tenant_id", b.Key.TenantID.String()),
		attribute.String("script.function", b.Function.String()),
		attribute.Int("script.inputs", len(b.Inputs)),
	)
	if b.Key.IsRule() {
		span.SetAttributes(attribute.String("iot.rule_id", b.Key.RuleID.String()),
			attribute.String("rule.version_id", b.Key.VersionID.String()),
			attribute.String("rule.node_id", b.Key.NodeID))
	} else {
		span.SetAttributes(attribute.String("iot.product_id", b.Key.ProductID.String()),
			attribute.Int64("script.version", b.Key.Version))
	}
	out, err := s.exec.Execute(ctx, b)
	failures := 0
	if err != nil {
		failures = len(b.Inputs)
		span.SetStatus(codes.Error, errorx.ReasonOf(err))
	} else {
		for _, r := range out {
			if r.Status != biz.OK {
				failures++
			}
		}
	}
	span.SetAttributes(attribute.Int("script.failures", failures))
	return out, err
}
