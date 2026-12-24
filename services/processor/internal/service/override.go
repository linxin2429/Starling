package service

import (
	"context"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	processorv1 "github.com/linxin2429/Starling/api/gen/go/iot/processor/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

// RegisterOverrideMessages 注册 processor 域错误的英文模板，中文使用领域错误的默认消息。
func RegisterOverrideMessages(catalog *errorx.Catalog) {
	catalog.Register(errorx.LangEnUS, map[string]string{
		biz.ErrOverrideProductNotFound.Reason(): "Product {product} not found",
		biz.ErrOverrideVersionMismatch.Reason(): "Script version {script_version} is not the published version " +
			"({current_version}); reload and try again",
	})
}

// OverrideService 提供平台管理员使用的脚本熔断干预管理接口。
type OverrideService struct {
	processorv1.UnimplementedProcessorScriptCircuitServiceServer
	uc *biz.Overrides
}

// NewOverrideService 创建干预 RPC 实现，方法权限由公共拦截器按 proto 注解校验。
func NewOverrideService(uc *biz.Overrides) *OverrideService { return &OverrideService{uc: uc} }

// GetProcessorScriptCircuit 查询最近一次人工干预，不读取各副本的自动熔断状态。
func (s *OverrideService) GetProcessorScriptCircuit(ctx context.Context,
	req *processorv1.GetProcessorScriptCircuitRequest,
) (*processorv1.ProcessorScriptCircuit, error) {
	id, err := overrideProduct(req.GetName())
	if err != nil {
		return nil, err
	}
	result, err := s.uc.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return OverrideCircuit(result), nil
}

// OpenProcessorScriptCircuit 打开指定脚本版本的熔断。
func (s *OverrideService) OpenProcessorScriptCircuit(ctx context.Context,
	req *processorv1.OpenProcessorScriptCircuitRequest,
) (*processorv1.ProcessorScriptCircuit, error) {
	return s.change(ctx, req.GetName(), req.GetScriptVersion(), biz.OverrideOpen)
}

// ResetProcessorScriptCircuit 重置指定版本的熔断与自动计数。
func (s *OverrideService) ResetProcessorScriptCircuit(ctx context.Context,
	req *processorv1.ResetProcessorScriptCircuitRequest,
) (*processorv1.ProcessorScriptCircuit, error) {
	return s.change(ctx, req.GetName(), req.GetScriptVersion(), biz.OverrideReset)
}

func (s *OverrideService) change(ctx context.Context, name string, version int64, action biz.OverrideAction,
) (*processorv1.ProcessorScriptCircuit, error) {
	id, err := overrideProduct(name)
	if err != nil {
		return nil, err
	}
	result, err := s.uc.Change(ctx, id, version, action)
	if err != nil {
		return nil, err
	}
	return OverrideCircuit(result), nil
}

func overrideProduct(name string) (uuid.UUID, error) {
	product := strings.TrimSuffix(strings.TrimPrefix(name, "products/"), "/processorScriptCircuit")
	id, err := uuid.Parse(product)
	if err != nil || id == uuid.Nil || name != (biz.OverrideKey{ProductID: id}).Name() {
		return uuid.Nil, errorx.InvalidField("name", "脚本熔断资源名无效")
	}
	return id, nil
}

// OverrideCircuit 把同一人工干预转换为 RPC 返回值与审计前后值，未干预时只返回资源名。
func OverrideCircuit(row biz.Override) *processorv1.ProcessorScriptCircuit {
	c := &processorv1.ProcessorScriptCircuit{Name: row.Name()}
	switch row.Action {
	case biz.OverrideOpen:
		c.Action = processorv1.ProcessorScriptCircuit_ACTION_OPEN
	case biz.OverrideReset:
		c.Action = processorv1.ProcessorScriptCircuit_ACTION_RESET
	default:
		return c
	}
	c.ScriptVersion = row.ScriptVersion
	c.Updater = "user:" + row.UserID.String()
	c.UpdateTime = timestamppb.New(row.UpdateTime)
	return c
}
