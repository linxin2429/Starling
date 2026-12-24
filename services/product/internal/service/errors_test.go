package service

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// TestErrorsMatchProto 校验 biz 哨兵与 ProductErrorReason 一一对应：reason 相同、错误类别相同、都有英文模板。
func TestErrorsMatchProto(t *testing.T) {
	t.Parallel()
	byReason := map[string]*errorx.Error{}
	for _, e := range allErrors {
		require.NotContains(t, byReason, e.Reason(), "重复的哨兵")
		byReason[e.Reason()] = e
	}
	for num, name := range productv1.ProductErrorReason_name {
		if num == 0 {
			continue
		}
		r := productv1.ProductErrorReason(num)
		reason := strings.TrimPrefix(name, "PRODUCT_ERROR_REASON_")
		require.Equal(t, reason, r.Reason())
		e, ok := byReason[reason]
		if !assert.True(t, ok, "biz 缺少 %s 的哨兵", reason) {
			continue
		}
		assert.Equal(t, int32(r.Code()), int32(e.Code()), "%s 的错误类别与 proto 不一致", reason)
		assert.Contains(t, englishMessages, reason, "%s 缺少英文模板", reason)
		assert.NotEmpty(t, e.Message())
	}
	assert.Len(t, byReason, len(productv1.ProductErrorReason_name)-1, "biz 中有 proto 未定义的 reason")
	assert.Len(t, englishMessages, len(byReason), "英文模板与哨兵一一对应")

	catalog := errorx.NewCatalog()
	RegisterMessages(catalog)
	e := errorx.From(byReason["PRODUCT_CONFIG_INVALID"].WithMetadata("field", "access.jitp_enabled",
		"rule", "jitp_requires_x509"))
	assert.Equal(t, "Product configuration field access.jitp_enabled violates rule jitp_requires_x509",
		catalog.Localize(e, errorx.LangEnUS))
	assert.Equal(t, "产品配置不满足跨字段规则", catalog.Localize(e, errorx.LangZhCN))
	for _, rule := range []string{"thing_model_not_published", "script_not_published"} {
		e = errorx.From(byReason["PRODUCT_NOT_PUBLISHABLE"].WithMetadata("rule", rule))
		assert.Equal(t, "The product cannot be published ("+rule+")", catalog.Localize(e, errorx.LangEnUS))
		assert.Equal(t, "产品不满足发布条件：须先发布物模型，透传产品还须先发布解析脚本", catalog.Localize(e, errorx.LangZhCN))
	}
}
