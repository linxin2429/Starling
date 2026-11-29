package service

import (
	"context"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// SecurityPolicyService 实现 iot.iam.v1.SecurityPolicyService：只做 proto 与领域对象的转换（掩码展开为叶子、
// 白名单解析、etag 与可信客户端 IP），合并、边界校验与自锁保护在 biz.PolicyUsecase。租户取自调用主体。
type SecurityPolicyService struct {
	iamv1.UnimplementedSecurityPolicyServiceServer

	policies *biz.PolicyUsecase
}

// NewSecurityPolicyService 创建安全策略服务。
func NewSecurityPolicyService(uc *biz.PolicyUsecase) *SecurityPolicyService {
	return &SecurityPolicyService{policies: uc}
}

// GetSecurityPolicy 实现 SecurityPolicyService：返回生效策略。
func (s *SecurityPolicyService) GetSecurityPolicy(ctx context.Context, _ *iamv1.GetSecurityPolicyRequest,
) (*iamv1.SecurityPolicy, error) {
	p, err := s.policies.Get(ctx)
	if err != nil {
		return nil, err
	}
	return policyToProto(p), nil
}

// UpdateSecurityPolicy 实现 SecurityPolicyService。
func (s *SecurityPolicyService) UpdateSecurityPolicy(ctx context.Context, req *iamv1.UpdateSecurityPolicyRequest,
) (*iamv1.SecurityPolicy, error) {
	in, err := policyUpdateFromProto(ctx, req)
	if err != nil {
		return nil, err
	}
	p, err := s.policies.Update(ctx, in)
	if err != nil {
		return nil, err
	}
	return policyToProto(p), nil
}
