package service

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	apigwv1 "github.com/linxin2429/Starling/api/gen/go/iot/apigw/v1"
	authnv1 "github.com/linxin2429/Starling/api/gen/go/iot/authn/v1"
	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// protoReasons 返回 common、authn、iam、apigw 四个错误原因枚举的 reason → 错误类别。
func protoReasons() map[string]errorx.Code {
	out := map[string]errorx.Code{}
	add := func(r errorx.ReasonCoder) { out[r.Reason()] = errorx.Code(r.Code()) }
	for n := range commonv1.CommonErrorReason_name {
		add(commonv1.CommonErrorReason(n))
	}
	for n := range authnv1.AuthnErrorReason_name {
		add(authnv1.AuthnErrorReason(n))
	}
	for n := range iamv1.IamErrorReason_name {
		add(iamv1.IamErrorReason(n))
	}
	for n := range apigwv1.ApigwErrorReason_name {
		add(apigwv1.ApigwErrorReason(n))
	}
	return out
}

// TestErrorsMatchProto 校验 biz 中的错误与 proto 错误原因一致（reason 存在、错误类别相同），且都有英文模板。
func TestErrorsMatchProto(t *testing.T) {
	t.Parallel()
	reasons := protoReasons()
	catalog := errorx.NewCatalog()
	RegisterMessages(catalog)
	for _, e := range allErrors {
		code, ok := reasons[e.Reason()]
		if !assert.True(t, ok, "%s 不是 proto 定义的错误原因", e.Reason()) {
			continue
		}
		assert.Equal(t, code, e.Code(), "%s 的错误类别与 proto 不一致", e.Reason())
		assert.NotEmpty(t, e.Message())
		en := catalog.Localize(e, errorx.LangEnUS)
		assert.NotEqual(t, e.Message(), en, "%s 缺少英文模板", e.Reason())
	}
	// apigw 域的错误原因全部有对应的错误
	for n := range apigwv1.ApigwErrorReason_name {
		if n == 0 {
			continue
		}
		r := apigwv1.ApigwErrorReason(n).Reason()
		found := false
		for _, e := range allErrors {
			found = found || e.Reason() == r
		}
		assert.True(t, found, "biz 缺少 %s", r)
	}
	// 网关自身产生的通用原因（路由、请求体、超时、取消）都有英文模板
	for _, r := range []string{
		errorx.ReasonRouteNotFound, errorx.ReasonMethodNotAllowed, errorx.ReasonRequestBodyTooLarge,
		errorx.ReasonTimeout, errorx.ReasonCanceled, errorx.ReasonRateLimited, errorx.ReasonConflict,
		errorx.ReasonInvalidArgument,
	} {
		require.Contains(t, englishMessages, r)
	}
	e := biz.ErrTenantNotFound.WithMetadata(biz.MetadataTenantID, "t9")
	assert.Equal(t, "Tenant t9 not found", catalog.Localize(e, errorx.LangEnUS))
	assert.Equal(t, "租户不存在", catalog.Localize(e, errorx.LangZhCN))
}
