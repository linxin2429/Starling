package server

import (
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/data"
	"github.com/linxin2429/Starling/services/product/internal/service"
)

// registerScript 装配脚本草稿、调试、发布与版本读取，审计只注册摘要。
func registerScript(w *wireCtx) ([]app.Component, error) {
	q := w.cfg.Quota
	uc := biz.NewScriptUsecase(biz.ScriptDeps{
		Tx: w.tx, Events: w.events, Auditor: w.auditor, IDs: w.ids, Metrics: w.metrics,
		Products: data.NewProductRepo(w.data), Scripts: data.NewScriptRepo(w.data),
		TopicClasses: data.NewTopicClassRepo(w.data),
		Runner:       data.NewScriptRunner(w.infra.script), Usage: data.NewUsageRepo(w.data, w.metrics),
		DraftLimiter: w.scriptDraft, PublishLimiter: w.scriptPublish,
		Quota: biz.Quota{TSLBytesPerTenant: q.TSLBytesPerTenant, ScriptVersionsPerProduct: q.ScriptVersionsPerProduct},
	})
	service.RegisterScriptAudit(w.auditCodec)
	productv1.RegisterScriptServiceServer(w.grpc.GRPC(), service.NewScriptService(uc, w.pager))
	return nil, nil
}
