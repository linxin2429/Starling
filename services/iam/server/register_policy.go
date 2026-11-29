package server

import (
	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/app"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
	"github.com/dengxinlin/iot-platform/services/iam/internal/service"
)

// registerPolicy 装配 SecurityPolicyService，并注册安全策略审计值的编码。
func registerPolicy(w *wireCtx) ([]app.Component, error) {
	uc := biz.NewPolicyUsecase(biz.PolicyDeps{
		Tx: w.tx, Versions: w.versions, Reader: w.policies, Repo: data.NewPolicyRepo(w.data), Bounds: w.bounds,
		Auditor: w.auditor,
	})
	service.RegisterPolicyAudit(w.auditCodec)
	iamv1.RegisterSecurityPolicyServiceServer(w.grpc.GRPC(), service.NewSecurityPolicyService(uc))
	return nil, nil
}
