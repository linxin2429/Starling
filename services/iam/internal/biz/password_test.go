package biz_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz/mock"
)

// fakeHasher 以「h:口令」作为哈希，记录比对次数。
type fakeHasher struct {
	verifies int
	err      error
}

func (h *fakeHasher) Hash(_ context.Context, pw string) (string, error) {
	if h.err != nil {
		return "", h.err
	}
	return "h:" + pw, nil
}

func (h *fakeHasher) Verify(_ context.Context, pw, encoded string) (bool, error) {
	h.verifies++
	if h.err != nil {
		return false, h.err
	}
	return encoded == "h:"+pw, nil
}

func (h *fakeHasher) NeedsRehash(string) bool { return false }

// weakSet 是测试用的弱口令表（按小写比较）。
type weakSet map[string]bool

func (w weakSet) IsWeak(pw string) bool { return w[strings.ToLower(pw)] }

func defaultPasswordPolicy() biz.PasswordPolicy { return biz.DefaultSecurityPolicy().Password }

func TestPasswordValidate(t *testing.T) {
	t.Parallel()
	p := biz.NewPasswords(&fakeHasher{}, weakSet{"password123!": true})
	policy := defaultPasswordPolicy() // 最小长度 12、字符类别 3、禁止包含登录名
	loose := biz.PasswordPolicy{MinLength: 1, MinCharacterClasses: 1}
	cases := []struct {
		name     string
		policy   biz.PasswordPolicy
		username string
		password string
		rule     string
	}{
		{"合规", policy, "alice", "Correct-Horse-42", ""},
		{"多字节字符按字符计数", policy, "alice", "口令口令口令口令口令口令Ab1", ""},
		{"超长", policy, "alice", strings.Repeat("Aa1-", 33), biz.PasswordRuleMaxLength},
		{"短于租户最小长度", policy, "alice", "Aa1-short", biz.PasswordRuleMinLength},
		{"任何策略都不能低于 8", loose, "alice", "Ab1-xyz", biz.PasswordRuleMinLength},
		{"字符类别不足", policy, "alice", "correcthorsebattery", biz.PasswordRuleCharacterClasses},
		{"包含登录名（不区分大小写）", policy, "alice", "My-ALICE-Pass-1", biz.PasswordRuleContainsUsername},
		{"不禁止登录名时允许", loose, "alice", "my-alice-pass", ""},
		{"弱口令表总是生效（不区分大小写）", loose, "alice", "PASSWORD123!", biz.PasswordRuleWeak},
	}
	for _, c := range cases {
		err := p.Validate(c.policy, c.username, c.password)
		if c.rule == "" {
			require.NoError(t, err, c.name)
			continue
		}
		require.ErrorIs(t, err, biz.ErrPasswordPolicy, c.name)
		// metadata 只有 errors.proto 注释列出的 rule（ERR-12）。
		assert.Equal(t, map[string]string{"rule": c.rule}, errorx.From(err).Metadata(), c.name)
	}
}

func TestPasswordCheckReuse(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	history := []string{"h:cur", "h:p1", "h:p2", "h:p3", "h:p4", "h:p5"}
	cases := []struct {
		name     string
		count    int
		current  string
		history  []string
		password string
		reused   bool
		verifies int
	}{
		{"与当前口令相同", 5, "h:cur", history, "cur", true, 1},
		{"与最近 5 次之一相同", 5, "h:cur", history, "p4", true, 5},
		{"超出 history_count 的旧口令可复用", 5, "h:cur", history, "p5", false, 5},
		{"历史中重复的当前哈希只比对一次", 3, "h:cur", history, "p2", true, 3},
		{"历史未含当前哈希时也比对当前口令", 2, "h:cur", []string{"h:p1"}, "p1", true, 2},
		{"history_count 为 0 不比对", 0, "h:cur", history, "cur", false, 0},
		{"新用户没有历史", 5, "", nil, "anything", false, 0},
		{"上限 24 次", 30, "h:x", manyHashes(30), "never", false, 24},
	}
	for _, c := range cases {
		h := &fakeHasher{}
		p := biz.NewPasswords(h, weakSet{})
		err := p.CheckReuse(ctx, biz.PasswordPolicy{HistoryCount: c.count}, c.current, c.history, c.password)
		if c.reused {
			require.ErrorIs(t, err, biz.ErrPasswordPolicy, c.name)
			assert.Equal(t, map[string]string{"rule": biz.PasswordRuleReused}, errorx.From(err).Metadata(), c.name)
		} else {
			require.NoError(t, err, c.name)
		}
		assert.Equal(t, c.verifies, h.verifies, c.name)
	}
	boom := errors.New("排队超时")
	err := biz.NewPasswords(&fakeHasher{err: boom}, weakSet{}).
		CheckReuse(ctx, biz.PasswordPolicy{HistoryCount: 1}, "h:x", nil, "pw")
	require.ErrorIs(t, err, boom)
}

func manyHashes(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("h:%d", i)
	}
	return out
}

func TestPasswordPrepare(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	policy := defaultPasswordPolicy()
	p := biz.NewPasswords(&fakeHasher{}, weakSet{})

	got, err := p.Prepare(ctx, policy, "alice", "Correct-Horse-42", "", nil, true)
	require.NoError(t, err)
	assert.Equal(t, biz.PasswordChange{
		Hash: "h:Correct-Horse-42", History: []string{"h:Correct-Horse-42"},
		ChangeRequired: true,
	}, got, "新建用户的历史只有新口令")

	got, err = p.Prepare(ctx, policy, "alice", "Another-Horse-43", "h:Correct-Horse-42",
		[]string{"h:Correct-Horse-42", "h:old"}, false)
	require.NoError(t, err)
	assert.Equal(t, []string{"h:Another-Horse-43", "h:Correct-Horse-42", "h:old"}, got.History, "新在前、去重")
	assert.False(t, got.ChangeRequired)

	got, err = p.Prepare(ctx, biz.PasswordPolicy{MinCharacterClasses: 1}, "", "brand-new-pass", "h:cur",
		manyHashes(30), true)
	require.NoError(t, err)
	assert.Len(t, got.History, biz.MaxPasswordHistory, "历史截断到 24 条")
	assert.Equal(t, []string{"h:brand-new-pass", "h:cur", "h:0"}, got.History[:3])

	_, err = p.Prepare(ctx, policy, "alice", "short", "", nil, true)
	require.ErrorIs(t, err, biz.ErrPasswordPolicy)
	_, err = p.Prepare(ctx, policy, "alice", "Correct-Horse-42", "h:Correct-Horse-42", nil, true)
	require.ErrorIs(t, err, biz.ErrPasswordPolicy, "与当前口令相同")

	ctrl := gomock.NewController(t)
	hasher := mock.NewMockPasswordHasher(ctrl)
	boom := errors.New("排队超时")
	hasher.EXPECT().Hash(gomock.Any(), "Correct-Horse-42").Return("", boom)
	_, err = biz.NewPasswords(hasher, weakSet{}).Prepare(ctx, policy, "alice", "Correct-Horse-42", "", nil, true)
	require.ErrorIs(t, err, boom)
	assert.Same(t, hasher, biz.NewPasswords(hasher, weakSet{}).Hasher())
}

func TestPasswordPolicyExpired(t *testing.T) {
	t.Parallel()
	updated := time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)
	p := biz.PasswordPolicy{MaxAge: 90 * 24 * time.Hour}
	assert.False(t, p.Expired(updated, updated.Add(89*24*time.Hour)))
	assert.True(t, p.Expired(updated, updated.Add(90*24*time.Hour)))
	assert.False(t, biz.PasswordPolicy{}.Expired(updated, updated.Add(1000*24*time.Hour)), "MaxAge 为 0 不过期")
}
