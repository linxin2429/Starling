package service

import (
	"context"
	"strings"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// CreateBroadcast 提交一次产品广播，响应不回传输入字节。
func (s *Service) CreateBroadcast(ctx context.Context, req *commandv1.CreateBroadcastRequest,
) (*commandv1.Broadcast, error) {
	key, err := request(req, "CreateBroadcast")
	if err != nil {
		return nil, err
	}
	b := req.GetBroadcast()
	return broadcastResult(s.use.CreateBroadcast(ctx, biz.BroadcastInput{
		Request: key, ProductKey: b.GetProductKey(), Path: b.GetPath(), QoS: b.GetQos(), Payload: b.GetPayload(),
	}))
}

// GetBroadcast 读取一次广播的汇总。
func (s *Service) GetBroadcast(ctx context.Context, req *commandv1.GetBroadcastRequest) (*commandv1.Broadcast, error) {
	missing := biz.ErrBroadcastNotFound.WithMetadata("broadcast", req.GetName())
	id, err := aip.ParseName(req.GetName(), "broadcasts", missing)
	if err != nil {
		return nil, err
	}
	return broadcastResult(s.use.GetBroadcast(ctx, id))
}

func (s *Service) circuit(ctx context.Context, name, action string, version int64,
) (*commandv1.CommandScriptCircuit, error) {
	resource, ok := strings.CutSuffix(name, "/commandScriptCircuit")
	if !ok {
		return nil, biz.ErrProductNotFound
	}
	id, err := aip.ParseName(resource, "products", biz.ErrProductNotFound.WithMetadata("product", resource))
	if err != nil {
		return nil, err
	}
	c, err := s.use.ScriptCircuit(ctx, id, action, version)
	if err != nil {
		return nil, err
	}
	kind := commandv1.CommandScriptCircuit_Action_value["ACTION_"+strings.ToUpper(c.Action)]
	return &commandv1.CommandScriptCircuit{
		Name: name, Action: commandv1.CommandScriptCircuit_Action(kind),
		ScriptVersion: c.Version, Updater: c.Updater, UpdateTime: stamp(c.UpdatedAt),
	}, nil
}

// GetCommandScriptCircuit 只返回最近一次人工干预。
func (s *Service) GetCommandScriptCircuit(ctx context.Context, req *commandv1.GetCommandScriptCircuitRequest,
) (*commandv1.CommandScriptCircuit, error) {
	return s.circuit(ctx, req.GetName(), "", 0)
}

// OpenCommandScriptCircuit 对当前发布版本打开本地编码熔断。
func (s *Service) OpenCommandScriptCircuit(ctx context.Context, req *commandv1.OpenCommandScriptCircuitRequest,
) (*commandv1.CommandScriptCircuit, error) {
	return s.circuit(ctx, req.GetName(), biz.CircuitOpen, req.GetScriptVersion())
}

// ResetCommandScriptCircuit 对当前发布版本登记一次清除自动熔断的操作。
func (s *Service) ResetCommandScriptCircuit(ctx context.Context, req *commandv1.ResetCommandScriptCircuitRequest,
) (*commandv1.CommandScriptCircuit, error) {
	return s.circuit(ctx, req.GetName(), biz.CircuitReset, req.GetScriptVersion())
}
