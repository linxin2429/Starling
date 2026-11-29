package server

import (
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
)

// registerInternal 注册 InternalService（各子领域钩子已为它补充依赖之后调用）。
func registerInternal(w *wireCtx) {
	iamv1.RegisterInternalServiceServer(w.grpc.GRPC(), w.internal)
}
