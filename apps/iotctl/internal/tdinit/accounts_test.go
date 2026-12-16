package tdinit_test

import (
	"context"
	"crypto/rand"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/iotctl/internal/tdinit"
	"github.com/linxin2429/Starling/pkg/tdx"
)

func TestAccountConfig(t *testing.T) {
	t.Parallel()
	conn := tdx.DefaultConfig()
	conn.User, conn.Password = "root", "Aa1"+rand.Text()
	conn.Endpoints = []string{"td:6041", "[::1]:6041"}
	accounts := tdinit.AccountConfig{WriterPassword: "Bb2" + rand.Text(), ReaderPassword: "Cc3" + rand.Text()}
	require.NoError(t, accounts.Validate(conn, false))
	require.ErrorContains(t, accounts.Validate(conn, true), "mesh_mtls")
	conn.TLS = true
	require.NoError(t, accounts.Validate(conn, true))
	conn.TLS, accounts.MeshMTLS = false, true
	require.NoError(t, accounts.Validate(conn, true))

	conn.Endpoints = []string{"td:0", conn.Password + "@td:6041"}
	conn.User = "other"
	accounts.WriterPassword, accounts.ReaderPassword = conn.Password, "a"
	err := accounts.Validate(conn, true)
	require.Error(t, err)
	for _, reason := range []string{"root 管理连接", "host:port", "端点与连接参数", "独立口令", "iot_reader"} {
		assert.ErrorContains(t, err, reason)
	}
	assert.NotContains(t, err.Error(), conn.Password)
}

type accountAdmin struct {
	readErr, createErr error
	skipWrite, raced   bool
	present            map[string]bool
}

func (a *accountAdmin) HasBusinessAccount(_ context.Context, name string) (bool, error) {
	return a.present[name], a.readErr
}

func (a *accountAdmin) CreateBusinessAccount(_ context.Context, name, _ string) (bool, error) {
	if a.createErr != nil {
		return false, a.createErr
	}
	if !a.skipWrite {
		a.present[name] = true
	}
	return !a.raced, nil
}

func TestEnsureAccounts(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := tdinit.AccountConfig{WriterPassword: "Aa1" + rand.Text(), ReaderPassword: "Bb2" + rand.Text()}
	verify := func(_ context.Context, name, password string) error {
		if name == tdx.WriterAccount && password == cfg.WriterPassword ||
			name == tdx.ReaderAccount && password == cfg.ReaderPassword {
			return nil
		}
		return errors.New(password)
	}
	admin := &accountAdmin{present: map[string]bool{}}
	_, err := cfg.EnsureAccounts(ctx, admin, verify, true)
	require.ErrorContains(t, err, "不存在")
	assert.Empty(t, admin.present)
	got, err := cfg.EnsureAccounts(ctx, admin, verify, false)
	require.NoError(t, err)
	assert.Equal(t, []tdinit.AccountResult{
		{Name: tdx.WriterAccount, Created: true}, {Name: tdx.ReaderAccount, Created: true},
	}, got)
	checked, err := cfg.EnsureAccounts(ctx, admin, verify, true)
	require.NoError(t, err)
	require.Len(t, checked, 2)
	assert.False(t, checked[0].Created)
	assert.False(t, checked[1].Created)

	admin.raced = true
	clear(admin.present)
	got, err = cfg.EnsureAccounts(ctx, admin, verify, false)
	require.NoError(t, err)
	assert.Equal(t, checked, got)
}

func TestAccountOperationErrors(t *testing.T) {
	t.Parallel()
	cfg := tdinit.AccountConfig{WriterPassword: "Aa1" + rand.Text(), ReaderPassword: "Bb2" + rand.Text()}
	raw := errors.New(cfg.WriterPassword)
	for _, tt := range []struct {
		name     string
		admin    accountAdmin
		loginErr error
		want     string
	}{
		{"目录不可用", accountAdmin{readErr: raw}, nil, "核查失败"},
		{"创建被拒绝", accountAdmin{createErr: raw}, nil, "创建失败"},
		{"创建后缺失", accountAdmin{skipWrite: true}, nil, "创建后未查到"},
		{"并发创建后错密", accountAdmin{raced: true}, raw, "登录核验失败"},
		{"上下文已取消", accountAdmin{readErr: context.Canceled}, nil, context.Canceled.Error()},
		{"上下文超时", accountAdmin{readErr: context.DeadlineExceeded}, nil, context.DeadlineExceeded.Error()},
		{"脱敏领域错误", accountAdmin{readErr: tdx.ErrUnavailable}, nil, "TDENGINE_UNAVAILABLE"},
		{"领域错误附带原文", accountAdmin{readErr: tdx.ErrUnavailable.WithCause(raw)}, nil, "核查失败"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			admin := tt.admin
			admin.present = map[string]bool{}
			verify := func(context.Context, string, string) error { return tt.loginErr }
			_, err := cfg.EnsureAccounts(t.Context(), &admin, verify, false)
			require.ErrorContains(t, err, tt.want)
			assert.NotContains(t, err.Error(), cfg.WriterPassword)
		})
	}
}
