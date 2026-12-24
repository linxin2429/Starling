package data

import (
	"context"
	"errors"

	"github.com/linxin2429/Starling/pkg/scriptclient"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// Encoder 只委托隔离的脚本服务执行透传转换。
type Encoder struct{ client *scriptclient.Client }

// NewEncoder 复用按执行池管理的脚本客户端。
func NewEncoder(c *scriptclient.Client) *Encoder { return &Encoder{client: c} }

// Reset 清除指定版本的本地自动熔断状态。
func (e *Encoder) Reset(p biz.Product) { e.client.ResetCircuit(p.TenantID, p.ID, p.ScriptVersion) }

// Encode 请求体是创建时的完整 JSON 请求；版本由本轮下发重新取得。
func (e *Encoder) Encode(ctx context.Context, p biz.Product, c biz.Command) ([]byte, biz.Outcome) {
	ref := scriptclient.ScriptRef{TenantID: p.TenantID, ProductID: p.ID, Version: p.ScriptVersion}
	input := scriptclient.Input{ID: c.ID.String(), Topic: c.Topic, Data: c.Payload}
	if !e.client.PoolAvailable(e.client.Pool(p.TenantID)) {
		return nil, biz.Outcome{Result: biz.ScriptUnavailable}
	}
	out, err := e.client.Encode(ctx, ref, []scriptclient.Input{input})
	return encoded(out, err)
}

func encoded(out []scriptclient.Output, err error) ([]byte, biz.Outcome) {
	switch {
	case errors.Is(err, scriptclient.ErrInvalidArgument), errors.Is(err, scriptclient.ErrScriptCorrupted):
		return nil, biz.Outcome{Result: biz.ScriptRejected, ScriptCode: 6801, Attempted: true}
	case errors.Is(err, scriptclient.ErrNotSent), errors.Is(err, scriptclient.ErrTenantOverloaded):
		return nil, biz.Outcome{Result: biz.ScriptUnavailable}
	case err != nil || len(out) != 1:
		return nil, biz.Outcome{Result: biz.ScriptUnavailable, Attempted: true}
	case out[0].DeviceCode != 200:
		return nil, biz.Outcome{Result: biz.ScriptError, ScriptCode: out[0].DeviceCode, Attempted: true}
	default:
		return out[0].Data, biz.Outcome{}
	}
}
