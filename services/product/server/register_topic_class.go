package server

import (
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/data"
	"github.com/linxin2429/Starling/services/product/internal/service"
)

// registerTopicClass 装配 Topic 类服务 TopicClassService（设计 G5、D4；规则见设备协议 §3.3），并注册 Topic 类的审计值编码。
func registerTopicClass(w *wireCtx) ([]app.Component, error) {
	uc := biz.NewTopicClassUsecase(biz.TopicClassDeps{
		Tx: w.tx, Events: w.events, Auditor: w.auditor, IDs: w.ids, Products: data.NewProductRepo(w.data),
		TopicClasses: data.NewTopicClassRepo(w.data), Scripts: data.NewScriptRepo(w.data), Metrics: w.metrics,
	})
	service.RegisterTopicClassAudit(w.auditCodec)
	productv1.RegisterTopicClassServiceServer(w.grpc.GRPC(), service.NewTopicClassService(uc))
	return nil, nil
}
