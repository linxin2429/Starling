package authn

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	authnv1 "github.com/linxin2429/Starling/api/gen/go/iot/authn/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// TestErrorReasonsConsistency 保证 proto 枚举的每个取值都有同名哨兵错误与英文消息（ERR-20、ERR-42）。
func TestErrorReasonsConsistency(t *testing.T) {
	t.Parallel()
	sentinels := map[string]*errorx.Error{}
	for _, e := range []*errorx.Error{
		ErrTokenInvalid, ErrTokenExpired, ErrSignatureInvalid, ErrSignatureExpired,
		ErrNonceReplayed, ErrSessionRevoked, ErrTokenRefreshRequired,
	} {
		sentinels[e.Reason()] = e
	}
	for num := range authnv1.AuthnErrorReason_name {
		r := authnv1.AuthnErrorReason(num)
		if r == authnv1.AuthnErrorReason_AUTHN_ERROR_REASON_UNSPECIFIED {
			continue
		}
		e, ok := sentinels[r.Reason()]
		require.True(t, ok, "缺少哨兵错误：%s", r.Reason())
		assert.Equal(t, errorx.Code(r.Code()), e.Code())
		assert.Equal(t, errorx.CodeUnauthenticated, e.Code())
		assert.Contains(t, englishMessages, r.Reason())
		delete(sentinels, r.Reason())
	}
	assert.Empty(t, sentinels, "存在 proto 中未定义的哨兵错误")

	c := errorx.NewCatalog()
	RegisterMessages(c)
	assert.Equal(t, "Token has expired", c.Localize(ErrTokenExpired, errorx.LangEnUS))
}
