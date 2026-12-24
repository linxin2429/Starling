package service

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	processorv1 "github.com/linxin2429/Starling/api/gen/go/iot/processor/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

func TestOverrideMessages(t *testing.T) {
	t.Parallel()
	catalog := errorx.NewCatalog()
	RegisterOverrideMessages(catalog)
	templates := map[string]struct {
		sentinel *errorx.Error
		en, zh   string
	}{
		"PROCESSOR_PRODUCT_NOT_FOUND": {biz.ErrOverrideProductNotFound, "Product p1 not found", "产品不存在"},
		"PROCESSOR_SCRIPT_VERSION_MISMATCH": {
			biz.ErrOverrideVersionMismatch,
			"Script version 7 is not the published version (8); reload and try again",
			"脚本版本不是当前已发布的版本，请重新读取后再操作",
		},
	}
	assert.Len(t, processorv1.ProcessorErrorReason_name, len(templates)+1)
	for n := range processorv1.ProcessorErrorReason_name {
		if n == 0 {
			continue
		}
		reason := processorv1.ProcessorErrorReason(n)
		tt, ok := templates[reason.Reason()]
		require.True(t, ok, "缺少 %s 的哨兵和模板", reason)
		assert.Equal(t, reason.Reason(), tt.sentinel.Reason())
		assert.Equal(t, reason.Code(), int32(tt.sentinel.Code()))
		err := tt.sentinel.WithMetadata("product", "p1", "script_version", "7", "current_version", "8")
		assert.Equal(t, tt.en, catalog.Localize(err, errorx.LangEnUS))
		assert.Equal(t, tt.zh, catalog.Localize(err, errorx.LangZhCN))
	}
}

func TestOverrideCircuit(t *testing.T) {
	t.Parallel()
	record := biz.Override{
		TenantID: idgen.New(), ProductID: idgen.New(), UserID: idgen.New(),
		ScriptVersion: 7, UpdateTime: time.UnixMilli(1_790_000_000_999),
	}
	want := &processorv1.ProcessorScriptCircuit{Name: "products/" + record.ProductID.String() + "/processorScriptCircuit"}
	assert.True(t, proto.Equal(want, OverrideCircuit(record)))
	want.Updater = "user:" + record.UserID.String()
	want.ScriptVersion = 7
	want.UpdateTime = timestamppb.New(record.UpdateTime)
	for action, code := range map[biz.OverrideAction]processorv1.ProcessorScriptCircuit_Action{
		biz.OverrideOpen:  processorv1.ProcessorScriptCircuit_ACTION_OPEN,
		biz.OverrideReset: processorv1.ProcessorScriptCircuit_ACTION_RESET,
	} {
		record.Action = action
		want.Action = code
		assert.True(t, proto.Equal(want, OverrideCircuit(record)))
	}
}

func TestOverrideRPCBadNames(t *testing.T) {
	t.Parallel()
	svc := NewOverrideService(nil)
	key := biz.OverrideKey{ProductID: idgen.New()}
	got, err := overrideProduct(key.Name())
	require.NoError(t, err)
	require.Equal(t, key.ProductID, got)
	for _, name := range []string{
		"", "products/bad/processorScriptCircuit", key.ProductID.String(),
		strings.ToUpper(key.Name()), (biz.OverrideKey{ProductID: uuid.Nil}).Name(),
		"tenant/t/" + key.Name(), key.Name() + "/", strings.Replace(key.Name(), "processor", "command", 1),
	} {
		ctx := t.Context()
		_, err := svc.GetProcessorScriptCircuit(ctx, &processorv1.GetProcessorScriptCircuitRequest{Name: name})
		assert.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument), name)
		_, err = svc.OpenProcessorScriptCircuit(ctx, &processorv1.OpenProcessorScriptCircuitRequest{Name: name})
		assert.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument), name)
		_, err = svc.ResetProcessorScriptCircuit(ctx, &processorv1.ResetProcessorScriptCircuitRequest{Name: name})
		assert.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument), name)
	}
}

func TestOverrideRPCDenied(t *testing.T) {
	t.Parallel()
	svc := NewOverrideService(biz.NewOverrides(nil, nil, nil, nil, nil, clock.Real()))
	name := (biz.OverrideKey{ProductID: idgen.New()}).Name()
	for _, tt := range []struct {
		name     string
		kind     principal.Type
		platform bool
		tenant   string
	}{
		{"租户管理员", principal.TypeUser, false, idgen.New().String()},
		{"租户应用", principal.TypeApp, false, idgen.New().String()},
		{"服务主体", principal.TypeService, false, idgen.New().String()},
		{"缺少租户", principal.TypeUser, true, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := principal.WithPrincipal(t.Context(), &principal.Principal{
				ID: idgen.New().String(), Type: tt.kind, TenantID: tt.tenant, PlatformAdmin: tt.platform,
			})
			_, err := svc.GetProcessorScriptCircuit(ctx, &processorv1.GetProcessorScriptCircuitRequest{Name: name})
			assert.True(t, errorx.IsReason(err, errorx.ReasonPermissionDenied))
			_, err = svc.OpenProcessorScriptCircuit(ctx, &processorv1.OpenProcessorScriptCircuitRequest{Name: name, ScriptVersion: 7})
			assert.True(t, errorx.IsReason(err, errorx.ReasonPermissionDenied))
			_, err = svc.ResetProcessorScriptCircuit(ctx, &processorv1.ResetProcessorScriptCircuitRequest{Name: name, ScriptVersion: 7})
			assert.True(t, errorx.IsReason(err, errorx.ReasonPermissionDenied))
		})
	}
}
