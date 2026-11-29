package data

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

func newAuthLocalFailures(t *testing.T, capacity int) (*LocalFailures, *clock.Fake) {
	t.Helper()
	ls, _, _ := newLoginState(t)
	clk := clock.NewFake(time.Date(2026, 11, 9, 8, 0, 0, 0, time.UTC))
	return NewLocalFailures(ls, capacity, clk), clk
}

func TestLocalFailuresCountAndWindow(t *testing.T) {
	t.Parallel()
	l, clk := newAuthLocalFailures(t, 10)
	s := biz.LoginSubject{TenantID: testTenant, TenantCode: "acme", Username: "alice"}
	const window = 15 * time.Minute

	assert.Equal(t, 0, l.Failures(s))
	for i := 1; i <= 3; i++ {
		assert.Equal(t, i, l.AddFailure(s, window))
	}
	assert.Equal(t, 3, l.Failures(s))
	assert.Equal(t, 3, l.Failures(biz.LoginSubject{TenantID: testTenant, Username: "ALICE"}), "键与 Valkey 相同：登录名不区分大小写")

	clk.Advance(window - time.Second)
	assert.Equal(t, 4, l.AddFailure(s, window), "窗口内累加（窗口自首次失败起算，不随后续失败延长）")
	clk.Advance(time.Second)
	assert.Equal(t, 0, l.Failures(s), "窗口到期")
	assert.Equal(t, 1, l.AddFailure(s, window), "窗口外从 1 开始")

	l.ClearFailures(s)
	assert.Equal(t, 0, l.Failures(s))
	l.ClearFailures(s) // 不存在时无操作
	assert.Equal(t, 1, l.AddFailure(s, window))
}

func TestLocalFailuresSymmetricTenantKey(t *testing.T) {
	t.Parallel()
	l, _ := newAuthLocalFailures(t, 10)
	const window = time.Minute
	unknown := biz.LoginSubject{TenantCode: "ghost", Username: "alice"}
	assert.Equal(t, 1, l.AddFailure(unknown, window), "不存在的租户同样计数")
	assert.Equal(t, 2, l.AddFailure(biz.LoginSubject{TenantCode: "GHOST", Username: "alice"}, window),
		"未知租户按编码（不区分大小写）的 HMAC 作为租户键")
	assert.Equal(t, 0, l.Failures(biz.LoginSubject{TenantCode: "other", Username: "alice"}))
	known := biz.LoginSubject{TenantID: testTenant, TenantCode: "ghost", Username: "alice"}
	assert.Equal(t, 0, l.Failures(known), "存在的租户以 ID 作为租户键，与编码无关")
	assert.Equal(t, 1, l.AddFailure(known, window))
}

func TestLocalFailuresLRU(t *testing.T) {
	t.Parallel()
	l, _ := newAuthLocalFailures(t, 2)
	const window = time.Hour
	a := biz.LoginSubject{TenantID: testTenant, Username: "a"}
	b := biz.LoginSubject{TenantID: testTenant, Username: "b"}
	c := biz.LoginSubject{TenantID: testTenant, Username: "c"}
	l.AddFailure(a, window)
	l.AddFailure(b, window)
	require.Equal(t, 1, l.Failures(a), "读取同样标记为最近使用")
	l.AddFailure(c, window)
	assert.Equal(t, 1, l.Failures(a))
	assert.Equal(t, 0, l.Failures(b), "淘汰最久未用的键")
	assert.Equal(t, 1, l.Failures(c))
	assert.Equal(t, 2, l.order.Len())
	assert.Len(t, l.items, 2)

	l0, _ := newAuthLocalFailures(t, 0)
	assert.Equal(t, 1, l0.capacity, "容量至少为 1")
}
