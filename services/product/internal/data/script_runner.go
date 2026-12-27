package data

import (
	"context"
	"errors"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/scriptclient"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// ScriptRunner 把 scriptclient 的调试调用适配为领域端口，脚本编译与执行始终在租户所在的池内。
type ScriptRunner struct{ client *scriptclient.Client }

// NewScriptRunner 创建运行草稿的适配器。
func NewScriptRunner(client *scriptclient.Client) *ScriptRunner { return &ScriptRunner{client: client} }

// RunDraft 调用一次脚本池。固定的关联 ID 仅用于匹配此次调用的单条结果。
func (r *ScriptRunner) RunDraft(ctx context.Context, d *biz.ScriptDraft, in biz.ScriptInput,
) (*biz.ScriptResult, error) {
	out, err := r.client.RunDraft(ctx, d.TenantID, d.ProductID, d.Source,
		scriptv1.RunDraftScriptRequest_Function(in.Function),
		scriptclient.Input{ID: "draft", Topic: in.Topic, Data: in.Data})
	if err != nil {
		return nil, scriptRunnerError(err)
	}
	return scriptResult(out), nil
}

func scriptResult(out scriptclient.DraftResult) *biz.ScriptResult {
	fns := make([]biz.ScriptFunction, len(out.ImplementedFunctions))
	for i, f := range out.ImplementedFunctions {
		fns[i] = biz.ScriptFunction(f)
	}
	return &biz.ScriptResult{
		Outcome: int32(out.Output.Status), Data: out.Output.Data,
		ErrorMessage: out.Output.ErrorMessage, Duration: out.Duration, Functions: fns,
	}
}

// scriptRunnerError 不转发依赖的错误正文与上下文，仅保留客户端可用的退避提示。
func scriptRunnerError(err error) error {
	if errors.Is(err, scriptclient.ErrPoolUnavailable) {
		return biz.ErrUnavailable
	}
	e := errorx.From(err)
	switch {
	case e.Reason() == scriptv1.ScriptErrorReason_SCRIPT_ERROR_REASON_SCRIPT_TENANT_BUSY.Reason():
		return errorx.ResourceExhausted(errorx.ReasonRateLimited, "该租户已有草稿在运行").
			WithMetadata("retry_after_ms", e.Metadata()["retry_after_ms"])
	case e.Code() == errorx.CodeInvalidArgument:
		return errorx.Internal(errorx.ReasonInternal, "脚本运行请求未通过服务端参数校验")
	default:
		return biz.ErrUnavailable
	}
}
