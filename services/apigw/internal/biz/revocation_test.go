package biz_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
	"github.com/linxin2429/Starling/services/apigw/internal/biz/mock"
)

var (
	homeTenant   = uuid.MustParse("0190a6b2-6c1e-7cc0-8000-0000000000a1")
	targetTenant = uuid.MustParse("0190a6b2-6c1e-7cc0-8000-0000000000a2")
	userID       = uuid.MustParse("0190a6b2-6c1e-7cc0-8000-0000000000b1")
	sessionID    = uuid.MustParse("0190a6b2-6c1e-7cc0-8000-0000000000c1")
)

// userToken 返回本人租户的令牌：uv 3，iat 为 t0 前 1 分钟。
func userToken() biz.UserToken {
	return biz.UserToken{
		Subject: userID.String(), TenantID: homeTenant.String(), SessionID: sessionID.String(), Roles: []string{"r1"},
		DataScope: principal.ScopeSelf, OrgIDs: []string{"o1"}, PermVersion: 7, UserVersion: 3,
		IssuedAt: t0.Add(-time.Minute), ExpiresAt: t0.Add(14 * time.Minute),
	}
}

func padmToken() biz.UserToken {
	tok := userToken()
	tok.PlatformAdmin = true
	return tok
}

// healthy 把状态表置为：已同步、两个租户正常、纪元已满 1 小时（不在恢复窗口内）。
func (e *stateEnv) healthy() {
	e.syncedWith(map[uuid.UUID]biz.TenantEntry{homeTenant: active(1), targetTenant: active(1)})
	e.state.set(func(m *memState) { m.epoch, m.hasEpoch = t0.Add(-time.Hour), true })
}

func TestGuardCheck(t *testing.T) {
	t.Parallel()
	getReq := biz.UserRequest{Method: "GET"}
	cases := []struct {
		name    string
		setup   func(e *stateEnv)
		tok     func(tok *biz.UserToken)
		req     biz.UserRequest
		wantErr error
		check   func(t *testing.T, e *stateEnv, p *principal.Principal)
	}{
		{name: "正常放行", req: getReq, check: func(t *testing.T, _ *stateEnv, p *principal.Principal) {
			assert.Equal(t, homeTenant.String(), p.TenantID)
			assert.Empty(t, p.HomeTenantID)
			assert.Equal(t, []string{"r1"}, p.Roles)
			assert.Equal(t, int64(7), p.PermVersion)
		}},
		{
			name: "令牌中的 ID 不是 UUID", tok: func(tok *biz.UserToken) { tok.SessionID = "s1" }, req: getReq,
			wantErr: biz.ErrTokenInvalid,
		},
		{
			name: "非平台管理员携带 X-Tenant-Id", req: biz.UserRequest{Method: "GET", TargetTenant: targetTenant.String()},
			wantErr: biz.ErrTenantMismatch, check: func(t *testing.T, e *stateEnv, _ *principal.Principal) {
				assert.Zero(t, e.state.reads, "头校验先于状态读取")
			},
		},
		{
			name: "X-Tenant-Id 格式非法", tok: func(tok *biz.UserToken) { tok.PlatformAdmin = true },
			req: biz.UserRequest{Method: "GET", TargetTenant: "tenant-x"}, wantErr: biz.ErrTenantHeaderInvalid,
		},
		{
			name: "X-Tenant-Id 不是规范的小写形式", tok: func(tok *biz.UserToken) { tok.PlatformAdmin = true },
			req:     biz.UserRequest{Method: "GET", TargetTenant: "0190A6B2-6C1E-7CC0-8000-0000000000A2"},
			wantErr: biz.ErrTenantHeaderInvalid,
		},
		{
			name: "状态读取失败", setup: func(e *stateEnv) { e.state.set(func(m *memState) { m.readErr = errors.New("x") }) },
			req: getReq, wantErr: biz.ErrStateUnavailable,
		},
		{name: "会话吊销优先于租户停用", setup: func(e *stateEnv) {
			e.state.set(func(m *memState) { m.revoked[sessionID] = true; m.tenants[homeTenant] = disabled(2) })
		}, req: getReq, wantErr: biz.ErrSessionRevoked},
		{name: "本人租户停用优先于需刷新", setup: func(e *stateEnv) {
			e.state.set(func(m *memState) { m.tenants[homeTenant] = disabled(2); m.minUV[userID] = 9 })
		}, req: getReq, wantErr: biz.ErrTenantDisabled},
		{
			name: "uv 低于下限", setup: func(e *stateEnv) { e.state.set(func(m *memState) { m.minUV[userID] = 4 }) },
			req: getReq, wantErr: biz.ErrTokenRefreshRequired,
		},
		{
			name: "uv 等于下限", setup: func(e *stateEnv) { e.state.set(func(m *memState) { m.minUV[userID] = 3 }) },
			req: getReq,
		},
		{
			name: "纪元缺失时初始化并要求刷新", setup: func(e *stateEnv) { e.state.set(func(m *memState) { m.hasEpoch = false }) },
			req: getReq, wantErr: biz.ErrTokenRefreshRequired, check: func(t *testing.T, e *stateEnv, _ *principal.Principal) {
				assert.Equal(t, 1, e.metrics.count("epoch", biz.EpochResetMissing))
				assert.True(t, e.state.hasEpoch)
			},
		},
		{
			name: "纪元缺失且初始化写入失败", setup: func(e *stateEnv) {
				e.state.set(func(m *memState) { m.hasEpoch = false; m.writeErr = biz.ErrStateUnavailable })
			}, req: getReq, wantErr: biz.ErrStateUnavailable,
			check: func(t *testing.T, e *stateEnv, _ *principal.Principal) {
				assert.Zero(t, e.metrics.count("epoch", biz.EpochResetMissing))
				assert.False(t, e.state.hasEpoch)
			},
		},
		{
			name: "恢复窗口内 iat 早于纪元加余量", setup: func(e *stateEnv) {
				e.state.set(func(m *memState) { m.epoch = t0.Add(-time.Minute) })
			}, tok: func(tok *biz.UserToken) { tok.IssuedAt = t0.Add(-time.Minute + time.Second) }, req: getReq,
			wantErr: biz.ErrTokenRefreshRequired,
		},
		{name: "恢复窗口内 iat 等于纪元加余量", setup: func(e *stateEnv) {
			e.state.set(func(m *memState) { m.epoch = t0.Add(-time.Minute) })
		}, tok: func(tok *biz.UserToken) { tok.IssuedAt = t0.Add(-time.Minute + 2*time.Second) }, req: getReq},
		{name: "纪元已满 20 分钟后不再比较 iat", setup: func(e *stateEnv) {
			e.state.set(func(m *memState) { m.epoch = t0.Add(-20 * time.Minute) })
		}, tok: func(tok *biz.UserToken) { tok.IssuedAt = t0.Add(-30 * time.Minute) }, req: getReq},
		{
			name: "代租户改写主体", tok: func(tok *biz.UserToken) { tok.PlatformAdmin = true },
			req: biz.UserRequest{Method: "POST", TargetTenant: targetTenant.String()},
			check: func(t *testing.T, _ *stateEnv, p *principal.Principal) {
				assert.Equal(t, targetTenant.String(), p.TenantID)
				assert.Equal(t, homeTenant.String(), p.HomeTenantID)
				assert.True(t, p.PlatformAdmin)
				assert.Empty(t, p.Roles)
				assert.Zero(t, p.PermVersion)
				assert.Equal(t, principal.ScopeAll, p.DataScope)
				assert.Empty(t, p.OrgIDs)
				assert.Equal(t, sessionID.String(), p.SessionID)
				assert.Equal(t, userID.String(), p.ID)
			},
		},
		{
			name: "代租户目标等于本人租户时不改写", tok: func(tok *biz.UserToken) { tok.PlatformAdmin = true },
			req: biz.UserRequest{Method: "GET", TargetTenant: homeTenant.String()},
			check: func(t *testing.T, _ *stateEnv, p *principal.Principal) {
				assert.Empty(t, p.HomeTenantID)
				assert.Equal(t, []string{"r1"}, p.Roles)
			},
		},
		{
			name: "目标租户停用时 GET 放行", setup: func(e *stateEnv) {
				e.state.set(func(m *memState) { m.tenants[targetTenant] = disabled(2) })
			}, tok: func(tok *biz.UserToken) { tok.PlatformAdmin = true },
			req: biz.UserRequest{Method: "GET", TargetTenant: targetTenant.String()},
		},
		{
			name: "目标租户停用时非 GET 拒绝", setup: func(e *stateEnv) {
				e.state.set(func(m *memState) { m.tenants[targetTenant] = disabled(2) })
			}, tok: func(tok *biz.UserToken) { tok.PlatformAdmin = true },
			req: biz.UserRequest{Method: "DELETE", TargetTenant: targetTenant.String()}, wantErr: biz.ErrTenantDisabled,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newStateEnv(t)
			e.healthy()
			if c.setup != nil {
				c.setup(e)
			}
			tok := userToken()
			if c.tok != nil {
				c.tok(&tok)
			}
			p, err := e.guard.Check(context.Background(), tok, c.req)
			if c.wantErr != nil {
				require.ErrorIs(t, err, c.wantErr)
				assert.Nil(t, p)
			} else {
				require.NoError(t, err)
				require.NotNil(t, p)
			}
			if c.check != nil {
				c.check(t, e, p)
			}
		})
	}
}

func TestGuardTenantHeaderMetadata(t *testing.T) {
	t.Parallel()
	e := newStateEnv(t)
	_, err := e.guard.Check(context.Background(), padmToken(), biz.UserRequest{Method: "GET", TargetTenant: "x"})
	require.ErrorIs(t, err, biz.ErrTenantHeaderInvalid)
	assert.Equal(t, "X-Tenant-Id", errorx.From(err).Metadata()[biz.MetadataHeader])
	assert.Equal(t, biz.ResultTenantMismatch, biz.AuthResultOf(err), "格式非法计入 tenant_mismatch")
}

func TestGuardUnsyncedTriggersRebuild(t *testing.T) {
	t.Parallel()
	e := newStateEnv(t)
	e.source.set(func(s *memSource) { s.records = []biz.TenantRecord{{TenantID: homeTenant, Entry: active(1)}} })
	_, err := e.guard.Check(context.Background(), userToken(), biz.UserRequest{Method: "GET"})
	require.ErrorIs(t, err, biz.ErrStateUnavailable)
	assert.Equal(t, "1", errorx.From(err).Metadata()[biz.MetadataRetryAfterSeconds])
	require.Eventually(t, e.state.isSynced, 5*time.Second, time.Millisecond, "触发的异步重建完成后表已同步")
	e.waitRebuilds(t, biz.RebuildUnsynced, "ok", 1)
	assert.Equal(t, 1, e.metrics.count("rebuild", biz.RebuildUnsynced, "ok"))
	_, err = e.guard.Check(context.Background(), userToken(), biz.UserRequest{Method: "GET"})
	require.ErrorIs(t, err, biz.ErrTokenRefreshRequired, "表恢复后纪元缺失：初始化并要求刷新")
}

func TestGuardUnknownTenant(t *testing.T) {
	t.Parallel()
	delegate := biz.UserRequest{Method: "GET", TargetTenant: targetTenant.String()}
	t.Run("目标租户经回源出现", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		e.healthy()
		e.state.set(func(m *memState) { delete(m.tenants, targetTenant) })
		e.source.set(func(s *memSource) {
			s.records = []biz.TenantRecord{{TenantID: homeTenant, Entry: active(1)}, {TenantID: targetTenant, Entry: active(1)}}
		})
		p, err := e.guard.Check(context.Background(), padmToken(), delegate)
		require.NoError(t, err)
		assert.Equal(t, targetTenant.String(), p.TenantID)
		assert.Equal(t, 1, e.metrics.count("rebuild", biz.RebuildUnknownTenant, "ok"))
	})
	t.Run("确定不存在的目标租户 404", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		e.healthy()
		e.state.set(func(m *memState) { delete(m.tenants, targetTenant) })
		_, err := e.guard.Check(context.Background(), padmToken(), delegate)
		require.ErrorIs(t, err, biz.ErrTenantNotFound)
		assert.Equal(t, targetTenant.String(), errorx.From(err).Metadata()[biz.MetadataTenantID])
		assert.Equal(t, biz.ResultTenantNotFound, biz.AuthResultOf(err))
	})
	t.Run("本人租户对账后仍缺失为 503", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		e.healthy()
		e.state.set(func(m *memState) { delete(m.tenants, homeTenant) })
		_, err := e.guard.Check(context.Background(), userToken(), biz.UserRequest{Method: "GET"})
		require.True(t, biz.IsTenantUnknown(err), "%v", err)
		assert.Equal(t, biz.ResultTenantUnknown, biz.AuthResultOf(err))
		assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
	})
	t.Run("回源失败为 503", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		e.healthy()
		e.state.set(func(m *memState) { delete(m.tenants, targetTenant) })
		e.source.set(func(s *memSource) {
			s.hook = func(context.Context, string) error { return errors.New("iam 不可用") }
		})
		_, err := e.guard.Check(context.Background(), padmToken(), delegate)
		require.True(t, biz.IsTenantUnknown(err), "%v", err)
		assert.Equal(t, 1, e.metrics.count("rebuild", biz.RebuildUnknownTenant, "error"))
	})
	t.Run("等待超时为 503", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		e.healthy()
		e.state.set(func(m *memState) { delete(m.tenants, targetTenant) })
		release := make(chan struct{})
		e.source.set(func(s *memSource) {
			s.hook = func(ctx context.Context, _ string) error {
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		})
		defer close(release)
		errc := make(chan error, 1)
		go func() {
			_, err := e.guard.Check(context.Background(), padmToken(), delegate)
			errc <- err
		}()
		e.waitTimers(t, 1)
		e.clk.Advance(time.Second)
		err := <-errc
		require.True(t, biz.IsTenantUnknown(err), "%v", err)
	})
	t.Run("只能复用更早开始的重建时为 503", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		e.healthy()
		require.NoError(t, e.tenants.RebuildNow(context.Background(), biz.RebuildStartup))
		e.state.set(func(m *memState) { delete(m.tenants, targetTenant) })
		e.clk.Advance(time.Second)
		errc := make(chan error, 1)
		go func() {
			_, err := e.guard.Check(context.Background(), padmToken(), delegate)
			errc <- err
		}()
		e.waitTimers(t, 2) // 等待者的 1s 与工作器的最小间隔（还剩 4s）
		e.clk.Advance(time.Second)
		err := <-errc
		require.True(t, biz.IsTenantUnknown(err), "最小间隔内不能开始新的重建，结论不确定：%v", err)
	})
	t.Run("等待期间更早的重建完成且出现租户即放行", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		e.healthy()
		e.state.set(func(m *memState) { delete(m.tenants, targetTenant) })
		release, entered := make(chan struct{}), make(chan struct{}, 1)
		e.source.set(func(s *memSource) {
			s.hook = func(context.Context, string) error {
				entered <- struct{}{}
				<-release
				return nil
			}
		})
		e.tenants.Trigger(biz.RebuildResync)
		<-entered // 第一次重建已开始、阻塞在回源
		errc := make(chan error, 1)
		go func() {
			_, err := e.guard.Check(context.Background(), padmToken(), delegate)
			errc <- err
		}()
		e.waitTimers(t, 1)
		e.source.set(func(s *memSource) {
			s.records = []biz.TenantRecord{{TenantID: targetTenant, Entry: active(3)}}
			s.hook = nil
		})
		close(release)
		require.NoError(t, <-errc)
	})
	// earlierThenOwn 让一次更早的重建与本请求触发的重建依次阻塞：更早的重建完成时表中仍没有目标租户，等待者重新读表后
	// 继续等待本请求的重建；返回本请求的结果通道与放行本请求重建的函数（放行前可修改列表）。
	earlierThenOwn := func(t *testing.T, e *stateEnv) (<-chan error, func()) {
		t.Helper()
		e.healthy()
		e.state.set(func(m *memState) { delete(m.tenants, targetTenant) })
		release1, release2, entered := make(chan struct{}), make(chan struct{}), make(chan struct{}, 2)
		runs := 0 // 工作器串行执行重建，hook 不会并发
		e.source.set(func(s *memSource) {
			s.hook = func(ctx context.Context, token string) error {
				if token != "" {
					return nil
				}
				runs++
				entered <- struct{}{}
				rel := release1
				if runs > 1 {
					rel = release2
				}
				select { // 须响应 ctx，否则用例失败时 t.Cleanup 会卡住
				case <-rel:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		})
		reads := func() (n int) {
			e.state.set(func(m *memState) { n = m.reads })
			return n
		}
		e.tenants.Trigger(biz.RebuildResync)
		<-entered                      // 更早的重建已开始并阻塞
		e.clk.Advance(5 * time.Second) // 先越过最小间隔：更早的重建一结束本请求的重建即可开始，不触发等待者的 1s 定时器
		errc := make(chan error, 1)
		go func() {
			_, err := e.guard.Check(context.Background(), padmToken(), delegate)
			errc <- err
		}()
		e.waitTimers(t, 1)
		r := reads()
		close(release1) // 更早的重建完成，表中仍没有目标租户
		<-entered       // 本请求的重建已开始并阻塞
		require.Eventually(t, func() bool { return reads() > r }, 5*time.Second, time.Millisecond, "等待者重新读表")
		require.Empty(t, errc, "更早的重建不是确定结论：继续等待")
		return errc, func() { close(release2) }
	}
	t.Run("更早的重建完成但没有租户时继续等待本请求的重建", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		errc, release := earlierThenOwn(t, e)
		e.source.set(func(s *memSource) { s.records = []biz.TenantRecord{{TenantID: targetTenant, Entry: active(3)}} })
		release()
		require.NoError(t, <-errc)
	})
	t.Run("只有本请求的重建能确定不存在", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		errc, release := earlierThenOwn(t, e)
		release()
		require.ErrorIs(t, <-errc, biz.ErrTenantNotFound)
	})
	t.Run("等待中请求取消", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		e.healthy()
		e.state.set(func(m *memState) { delete(m.tenants, targetTenant) })
		release := make(chan struct{})
		defer close(release)
		e.source.set(func(s *memSource) {
			s.hook = func(ctx context.Context, _ string) error {
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		})
		ctx, cancel := context.WithCancel(context.Background())
		errc := make(chan error, 1)
		go func() {
			_, err := e.guard.Check(ctx, padmToken(), delegate)
			errc <- err
		}()
		e.waitTimers(t, 1)
		cancel()
		err := <-errc
		require.ErrorIs(t, err, context.Canceled)
		assert.False(t, biz.IsTenantUnknown(err), "客户端取消不计 tenant_unknown")
		assert.Equal(t, errorx.CodeCanceled, errorx.CodeOf(err))
		assert.Equal(t, biz.ResultUnavailable, biz.AuthResultOf(err))
	})
	for name, after := range map[string]func(m *memState){
		"重建后读表失败": func(m *memState) { m.readErr = errors.New("x") },
		"重建后表未同步": func(m *memState) { m.forceUnsynced = true },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newStateEnv(t)
			e.healthy()
			e.state.set(func(m *memState) { delete(m.tenants, targetTenant) })
			e.source.set(func(s *memSource) {
				s.hook = func(context.Context, string) error {
					e.state.set(after) // 只影响读取，重建本身成功
					return nil
				}
			})
			_, err := e.guard.Check(context.Background(), padmToken(), delegate)
			require.True(t, biz.IsTenantUnknown(err), "%v", err)
			assert.Equal(t, 1, e.metrics.count("rebuild", biz.RebuildUnknownTenant, "ok"))
		})
	}
}

func TestGuardAccessKey(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		setup    func(e *stateEnv)
		signedAt time.Time
		wantErr  error
	}{
		{name: "正常", signedAt: t0},
		{
			name: "租户停用", setup: func(e *stateEnv) { e.state.set(func(m *memState) { m.tenants[homeTenant] = disabled(2) }) },
			signedAt: t0, wantErr: biz.ErrTenantDisabled,
		},
		{
			name: "未同步", setup: func(e *stateEnv) { e.state.set(func(m *memState) { m.synced = false }) },
			signedAt: t0, wantErr: biz.ErrStateUnavailable,
		},
		{name: "nonce 恢复窗口内早于纪元加余量", setup: func(e *stateEnv) {
			e.state.set(func(m *memState) { m.epoch = t0.Add(-time.Minute) })
		}, signedAt: t0.Add(-time.Minute + 1500*time.Millisecond), wantErr: biz.ErrSignatureExpired},
		{name: "nonce 恢复窗口内晚于纪元加余量（按秒截断）", setup: func(e *stateEnv) {
			e.state.set(func(m *memState) { m.epoch = t0.Add(-time.Minute) })
		}, signedAt: t0.Add(-time.Minute + 2*time.Second)},
		{name: "满 2 倍签名时间窗后不再比较", setup: func(e *stateEnv) {
			e.state.set(func(m *memState) { m.epoch = t0.Add(-10 * time.Minute) })
		}, signedAt: t0.Add(-11 * time.Minute)},
		{name: "纪元缺失时初始化后拒绝更早的签名", setup: func(e *stateEnv) {
			e.state.set(func(m *memState) { m.hasEpoch = false })
		}, signedAt: t0.Add(-time.Second), wantErr: biz.ErrSignatureExpired},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newStateEnv(t)
			e.healthy()
			if c.setup != nil {
				c.setup(e)
			}
			err := e.guard.CheckApp(context.Background(), homeTenant, c.signedAt)
			if c.wantErr == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, c.wantErr)
		})
	}
	t.Run("应用租户未知时回源", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		e.healthy()
		e.state.set(func(m *memState) { delete(m.tenants, homeTenant) })
		err := e.guard.CheckApp(context.Background(), homeTenant, t0)
		require.True(t, biz.IsTenantUnknown(err), "%v", err)
	})
	t.Run("纪元缺失且初始化写入失败", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		e.healthy()
		e.state.set(func(m *memState) { m.hasEpoch = false; m.writeErr = biz.ErrStateUnavailable })
		err := e.guard.CheckApp(context.Background(), homeTenant, t0)
		require.ErrorIs(t, err, biz.ErrStateUnavailable)
		assert.Zero(t, e.metrics.count("epoch", biz.EpochResetMissing))
	})
}

func TestGuardPrecheckTenant(t *testing.T) {
	t.Parallel()
	e := newStateEnv(t)
	e.healthy()
	e.state.set(func(m *memState) { m.tenants[targetTenant] = disabled(4) })
	other := uuid.MustParse("0190a6b2-6c1e-7cc0-8000-0000000000ff")
	for tenant, want := range map[uuid.UUID]biz.TenantPrecheck{
		homeTenant: biz.PrecheckActive, targetTenant: biz.PrecheckDisabled, other: biz.PrecheckUnknown,
	} {
		got, err := e.guard.PrecheckTenant(context.Background(), tenant)
		require.NoError(t, err)
		assert.Equal(t, want, got, tenant)
	}
	assert.Zero(t, e.source.callCount(), "预过滤遇到未知租户不触发重建")

	e.state.set(func(m *memState) { m.synced = false })
	_, err := e.guard.PrecheckTenant(context.Background(), homeTenant)
	require.ErrorIs(t, err, biz.ErrStateUnavailable)
	e.state.set(func(m *memState) { m.readErr = errors.New("x") })
	_, err = e.guard.PrecheckTenant(context.Background(), homeTenant)
	require.ErrorIs(t, err, biz.ErrStateUnavailable)
}

func TestNewGuardValidation(t *testing.T) {
	t.Parallel()
	e := newStateEnv(t)
	_, err := biz.NewGuard(nil, e.epochs, e.tenants, e.clk, e.cfg)
	require.Error(t, err)
	bad := e.cfg
	bad.UnknownWait = 0
	_, err = biz.NewGuard(e.state, e.epochs, e.tenants, e.clk, bad)
	require.Error(t, err)
	_, err = biz.NewEpochs(nil, e.metrics)
	require.Error(t, err)
	_, err = biz.NewRevocationApplier(e.state, e.metrics, e.clk, 0)
	require.Error(t, err)
}

func TestRevocationApplier(t *testing.T) {
	t.Parallel()
	sessions := []uuid.UUID{sessionID}
	cases := []struct {
		name       string
		rev        biz.Revocation
		writeErr   error
		wantErr    error
		wantMetric []string
	}{
		{name: "吊销会话", rev: biz.Revocation{
			TenantID: homeTenant, UserID: userID, SessionIDs: sessions,
			OccurTime: t0.Add(-time.Second),
		}, wantMetric: []string{biz.RevocationKindSession, biz.RevocationApplied}},
		{name: "提升 uv 下限", rev: biz.Revocation{
			TenantID: homeTenant, UserID: userID, RefreshAllowed: true,
			MinUserVersion: 5, OccurTime: t0,
		}, wantMetric: []string{biz.RevocationKindUserVersion, biz.RevocationApplied}},
		{
			name: "缺少会话", rev: biz.Revocation{TenantID: homeTenant, UserID: userID, OccurTime: t0},
			wantErr: biz.ErrInvalidEvent, wantMetric: []string{biz.RevocationKindSession, biz.RevocationInvalid},
		},
		{
			name: "uv 下限非正", rev: biz.Revocation{TenantID: homeTenant, UserID: userID, RefreshAllowed: true, OccurTime: t0},
			wantErr: biz.ErrInvalidEvent, wantMetric: []string{biz.RevocationKindUserVersion, biz.RevocationInvalid},
		},
		{
			name: "缺少租户", rev: biz.Revocation{UserID: userID, SessionIDs: sessions, OccurTime: t0},
			wantErr: biz.ErrInvalidEvent, wantMetric: []string{biz.RevocationKindSession, biz.RevocationInvalid},
		},
		{
			name: "缺少发生时间", rev: biz.Revocation{TenantID: homeTenant, UserID: userID, SessionIDs: sessions},
			wantErr: biz.ErrInvalidEvent, wantMetric: []string{biz.RevocationKindSession, biz.RevocationInvalid},
		},
		{name: "会话 ID 为空", rev: biz.Revocation{
			TenantID: homeTenant, UserID: userID, SessionIDs: []uuid.UUID{uuid.Nil},
			OccurTime: t0,
		}, wantErr: biz.ErrInvalidEvent, wantMetric: []string{biz.RevocationKindSession, biz.RevocationInvalid}},
		{
			name: "超过 entry_ttl 跳过", rev: biz.Revocation{
				TenantID: homeTenant, UserID: userID, SessionIDs: sessions,
				OccurTime: t0.Add(-20 * time.Minute),
			}, wantErr: biz.ErrEventExpired,
			wantMetric: []string{biz.RevocationKindSession, biz.RevocationExpired},
		},
		{
			name: "写入失败", rev: biz.Revocation{TenantID: homeTenant, UserID: userID, SessionIDs: sessions, OccurTime: t0},
			writeErr: biz.ErrStateUnavailable, wantErr: biz.ErrStateUnavailable,
			wantMetric: []string{biz.RevocationKindSession, biz.RevocationError},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newStateEnv(t)
			e.state.set(func(m *memState) { m.writeErr = c.writeErr })
			a, err := biz.NewRevocationApplier(e.state, e.metrics, e.clk, 20*time.Minute)
			require.NoError(t, err)
			err = a.Apply(context.Background(), c.rev)
			if c.wantErr != nil {
				require.ErrorIs(t, err, c.wantErr)
			} else {
				require.NoError(t, err)
				assert.Len(t, e.metrics.lags, 1)
			}
			assert.Equal(t, 1, e.metrics.count(append([]string{"revocation"}, c.wantMetric...)...))
		})
	}
	t.Run("无法解码", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		a, err := biz.NewRevocationApplier(e.state, e.metrics, e.clk, 20*time.Minute)
		require.NoError(t, err)
		require.ErrorIs(t, a.Reject(errors.New("坏消息")), biz.ErrInvalidEvent)
		assert.Equal(t, 1, e.metrics.count("revocation", biz.RevocationKindSession, biz.RevocationInvalid))
	})
}

func TestEpochs(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	store := mock.NewMockEpochStore(ctrl)
	m := newRecMetrics()
	epochs, err := biz.NewEpochs(store, m)
	require.NoError(t, err)
	ctx := context.Background()

	store.EXPECT().InitEpoch(gomock.Any()).Return(t0, false, nil)
	got, err := epochs.Init(ctx)
	require.NoError(t, err)
	assert.Equal(t, t0, got)
	assert.Zero(t, m.count("epoch", biz.EpochResetMissing), "纪元已存在时不计数")

	store.EXPECT().InitEpoch(gomock.Any()).Return(time.Time{}, false, biz.ErrStateUnavailable)
	_, err = epochs.Init(ctx)
	require.ErrorIs(t, err, biz.ErrStateUnavailable)

	store.EXPECT().ResetEpoch(gomock.Any()).Return(t0, nil)
	_, err = epochs.Reset(ctx, biz.EpochResetConsumerGap)
	require.NoError(t, err)
	assert.Equal(t, 1, m.count("epoch", biz.EpochResetConsumerGap))

	store.EXPECT().ResetEpoch(gomock.Any()).Return(time.Time{}, biz.ErrStateUnavailable)
	_, err = epochs.Reset(ctx, biz.EpochResetDLQ)
	require.ErrorIs(t, err, biz.ErrStateUnavailable)
	assert.Zero(t, m.count("epoch", biz.EpochResetDLQ), "失败不计数")
}

func TestBackoffDelay(t *testing.T) {
	t.Parallel()
	b := biz.DefaultRecoveryBackoff
	for attempt, want := range map[int]time.Duration{
		1: time.Second, 2: 2 * time.Second, 5: 16 * time.Second, 6: 30 * time.Second, 50: 30 * time.Second,
	} {
		assert.Equal(t, want, b.Delay(attempt), attempt)
	}
}

func TestRecovery(t *testing.T) {
	t.Parallel()
	e := newStateEnv(t)
	var calls atomic.Int32
	done := make(chan struct{}, 1)
	var logs bytes.Buffer
	r := biz.NewRecovery("test", func(context.Context) error {
		if calls.Add(1) < 3 {
			return errors.New("暂时失败")
		}
		done <- struct{}{}
		return nil
	}, e.clk, slog.New(slog.NewTextHandler(&logs, nil)), biz.DefaultRecoveryBackoff) // 只在 Run 退出后读取
	ctx, cancel := context.WithCancel(context.Background())
	r.Trigger()
	r.Trigger() // Run 启动前连续置位，只留下一个待处理标记
	exited := make(chan error, 1)
	go func() { exited <- r.Run(ctx) }()

	e.waitTimers(t, 1)
	e.clk.Advance(time.Second) // 第 1 次失败后等待 1s
	e.waitTimers(t, 1)
	e.clk.Advance(2 * time.Second) // 第 2 次失败后等待 2s
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("后台处置未在重试后完成")
	}
	// 两次置位已合并：成功后 Run 回到等待，不再执行 action
	require.Never(t, func() bool { return calls.Load() != 3 }, 50*time.Millisecond, time.Millisecond)

	// 再次置位后立即执行；退避等待中取消时退出
	calls.Store(0)
	r.Trigger()
	e.waitTimers(t, 1)
	cancel()
	select {
	case err := <-exited:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("取消后 Run 未退出")
	}
	// action 自行记录失败原因：Run 不重复记录 WARN，只记录完成
	assert.NotContains(t, logs.String(), "level=WARN")
	assert.Contains(t, logs.String(), "DLQ 后台处置完成")
}

func TestRetryUntil(t *testing.T) {
	t.Parallel()
	e := newStateEnv(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	assert.False(t, biz.RetryUntil(ctx, e.clk, biz.DefaultRecoveryBackoff, func(context.Context) error {
		return errors.New("失败")
	}), "ctx 已取消时第一次失败后即返回 false")
	assert.True(t, biz.RetryUntil(context.Background(), e.clk, biz.DefaultRecoveryBackoff,
		func(context.Context) error { return nil }))
}
