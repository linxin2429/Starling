//go:build integration

package data_test

import (
	"context"
	"fmt"
	"net/netip"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
	"github.com/dengxinlin/iot-platform/services/iam/internal/testutil"
)

// policyRead 在租户事务中经 PolicyReader 读取已存储的策略。
func policyRead(t *testing.T, e *env, tenant uuid.UUID) *biz.SecurityPolicy {
	t.Helper()
	var out *biz.SecurityPolicy
	require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		var err error
		out, err = data.NewPolicyReader(e.data).GetSecurityPolicy(ctx, tenant)
		return err
	}))
	return out
}

func TestPolicyRepoUpdate(t *testing.T) {
	e := newEnv(t)
	repo := data.NewPolicyRepo(e.data)
	a := e.d.CreateTenant(t, testutil.TenantSpec{})
	b := e.d.CreateTenant(t, testutil.TenantSpec{})
	before := policyRead(t, e, a)
	require.Equal(t, int64(1), before.Revision)

	// 写入完整策略：revision + 1、updated_at 为当前时间、updated_by 取调用主体；读回与写入一致。
	e.clk.Advance(time.Hour)
	want := biz.DefaultSecurityPolicy()
	want.Password.MinLength = 14
	want.LoginIPAllowlist = []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24"), netip.MustParsePrefix("2001:db8::/32")}
	actor := uuid.New()
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{
		Type: principal.TypeUser, ID: actor.String(), TenantID: a.String(),
	})
	var (
		rev int64
		at  time.Time
	)
	require.NoError(t, e.tx.InTx(ctx, a, func(ctx context.Context) error {
		var err error
		rev, at, err = repo.UpdateSecurityPolicy(ctx, a, &want)
		return err
	}))
	assert.Equal(t, int64(2), rev)
	assert.True(t, at.Equal(testNow.Add(time.Hour)), "updated_at = %v", at)
	got := policyRead(t, e, a)
	assert.Equal(t, rev, got.Revision)
	assert.True(t, got.UpdatedAt.Equal(at))
	got.Revision, got.UpdatedAt = 0, time.Time{}
	assert.Equal(t, want, *got)
	var updatedBy string
	require.NoError(t, e.tx.InTx(t.Context(), a, func(ctx context.Context) error {
		return e.d.App.Conn(ctx).Raw("SELECT updated_by FROM tenant_setting WHERE tenant_id = ?", a).Row().
			Scan(&updatedBy)
	}))
	assert.Equal(t, "user:"+actor.String(), updatedBy)

	// 编码超过 16 KiB：SECURITY_POLICY_INVALID（field security_policy），不写入。
	big := want
	big.LoginIPAllowlist = nil
	for i := range 400 {
		big.LoginIPAllowlist = append(big.LoginIPAllowlist,
			netip.MustParsePrefix(fmt.Sprintf("2001:db8:ffff:ffff:ffff:ffff:ffff:%04x/128", i)))
	}
	err := e.tx.InTx(t.Context(), a, func(ctx context.Context) error {
		_, _, err := repo.UpdateSecurityPolicy(ctx, a, &big)
		return err
	})
	require.ErrorIs(t, err, biz.ErrSecurityPolicyInvalid)
	assert.Equal(t, "security_policy", errorx.From(err).Metadata()["field"])
	assert.Equal(t, int64(2), policyRead(t, e, a).Revision, "超限时不写入")

	// RLS：在租户 B 的事务中更新租户 A 的策略，0 行受影响，返回 TENANT_NOT_FOUND。
	err = e.tx.InTx(t.Context(), b, func(ctx context.Context) error {
		_, _, err := repo.UpdateSecurityPolicy(ctx, a, &want)
		return err
	})
	require.ErrorIs(t, err, biz.ErrTenantNotFound)
	assert.Equal(t, a.String(), errorx.From(err).Metadata()["tenant_id"])
	assert.Equal(t, int64(2), policyRead(t, e, a).Revision, "其他租户的策略不受影响")
	assert.Equal(t, int64(1), policyRead(t, e, b).Revision)
}
