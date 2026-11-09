package service

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

// TestErrorsMatchProto 校验 biz 哨兵与 IamErrorReason 一一对应：reason 相同、错误类别相同、都有英文模板。
func TestErrorsMatchProto(t *testing.T) {
	t.Parallel()
	byReason := map[string]*errorx.Error{}
	for _, e := range allErrors {
		require.NotContains(t, byReason, e.Reason(), "重复的哨兵")
		byReason[e.Reason()] = e
	}
	for num, name := range iamv1.IamErrorReason_name {
		if num == 0 {
			continue
		}
		r := iamv1.IamErrorReason(num)
		reason := strings.TrimPrefix(name, "IAM_ERROR_REASON_")
		require.Equal(t, reason, r.Reason())
		e, ok := byReason[reason]
		if !assert.True(t, ok, "biz 缺少 %s 的哨兵", reason) {
			continue
		}
		assert.Equal(t, int32(r.Code()), int32(e.Code()), "%s 的错误类别与 proto 不一致", reason)
		assert.Contains(t, englishMessages, reason, "%s 缺少英文模板", reason)
		assert.NotEmpty(t, e.Message())
	}
	assert.Len(t, byReason, len(iamv1.IamErrorReason_name)-1, "biz 中有 proto 未定义的 reason")

	catalog := errorx.NewCatalog()
	RegisterMessages(catalog)
	e := errorx.From(byReason["FEATURE_NOT_ENABLED"].WithMetadata("feature", "open_api"))
	assert.Equal(t, "Feature open_api is not enabled for this tenant", catalog.Localize(e, errorx.LangEnUS))
	assert.Equal(t, "租户未开通该功能", catalog.Localize(e, errorx.LangZhCN))
}
