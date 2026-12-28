package data

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel"

	"github.com/linxin2429/Starling/pkg/scriptclient"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

// Scripts 转换共享脚本客户端的错误与来源标签，不传播脚本异常文本。
type Scripts struct{ *scriptclient.Client }

// Decode 在同一产品版本上批量解码。
func (s Scripts) Decode(ctx context.Context, ref biz.ScriptRef, in []biz.ScriptInput) ([]biz.ScriptOutput, error) {
	ctx, span := otel.Tracer("processor").Start(ctx, "processor.Decode")
	defer span.End()
	return scriptCall(ctx, s.Client.Decode, ref, in)
}

// Encode 调用应答编码函数。
func (s Scripts) Encode(ctx context.Context, ref biz.ScriptRef, in []biz.ScriptInput) ([]biz.ScriptOutput, error) {
	return scriptCall(ctx, s.Client.Encode, ref, in)
}

// Transform 只转换授权的自定义 Topic。
func (s Scripts) Transform(ctx context.Context, ref biz.ScriptRef, in []biz.ScriptInput) ([]biz.ScriptOutput, error) {
	return scriptCall(ctx, s.Client.Transform, ref, in)
}

type scriptRPC func(context.Context, scriptclient.ScriptRef, []scriptclient.Input) ([]scriptclient.Output, error)

func scriptCall(ctx context.Context, call scriptRPC, ref biz.ScriptRef,
	in []biz.ScriptInput,
) ([]biz.ScriptOutput, error) {
	inputs := make([]scriptclient.Input, len(in))
	for i, item := range in {
		inputs[i] = scriptclient.Input(item)
	}
	outputs, err := call(ctx, scriptclient.ScriptRef{
		TenantID: ref.TenantID, ProductID: ref.ProductID, Version: ref.Version,
	}, inputs)
	if err != nil {
		switch {
		case errors.Is(err, scriptclient.ErrTenantOverloaded):
			return nil, biz.ErrTenantOverloaded
		case errors.Is(err, scriptclient.ErrScriptCorrupted), errors.Is(err, scriptclient.ErrInvalidArgument):
			return nil, biz.ErrScriptCorrupted
		default:
			return nil, biz.ErrPoolUnavailable
		}
	}
	res := make([]biz.ScriptOutput, len(outputs))
	for i, out := range outputs {
		code := alink.Code(out.DeviceCode)
		res[i] = biz.ScriptOutput{Code: code, Data: out.Data, Reason: scriptReason(code, out.Reason)}
	}
	return res, nil
}

func scriptReason(code alink.Code, reason string) string {
	switch {
	case code == alink.CodeOK:
		return ""
	case code == alink.CodeScriptNotFound:
		return "script_missing"
	case code == alink.CodeScriptTimeout:
		return "script_timeout"
	case reason == "client_circuit_open" || reason == "circuit_open":
		return "script_circuit_open"
	default:
		return "script_failed"
	}
}
