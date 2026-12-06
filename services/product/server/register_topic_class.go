package server

import (
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/app"
)

// registerTopicClass 装配Topic 类服务 TopicClassService（T4 替换为真实实现）：T1 桩，全部方法经鉴权后返回 UNIMPLEMENTED。
func registerTopicClass(w *wireCtx) ([]app.Component, error) {
	productv1.RegisterTopicClassServiceServer(w.grpc.GRPC(), productv1.UnimplementedTopicClassServiceServer{})
	return nil, nil
}
