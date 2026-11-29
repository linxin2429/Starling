package biz

import (
	"context"
	"strings"

	"github.com/google/uuid"
)

// 本文件实现 iam user unlock 的 break-glass 运维（设计文档第 4 节）：运维直连库按租户编码与登录名解锁用户，可选强制下线。
// 操作者为 system:iam-cli；直连库的动作每次都在平台租户留痕（吊销数为 0、本来未锁定也记），平台审计与对应的写入同事务提交。

// BreakGlassDeps 是 break-glass 运维的依赖。
type BreakGlassDeps struct {
	Tx       Transactor
	Tenants  TenantReader
	Users    UserRepo
	Versions *Versions
	Auditor  Auditor
	// Unlocker 为用户用例（解锁复用 UnlockByUsername：库内清零 → 平台审计 → 删除 Valkey 锁标记）。
	Unlocker *UserUsecase
}

// BreakGlass 实现 iam user unlock。可并发使用。
type BreakGlass struct {
	d BreakGlassDeps
}

// NewBreakGlass 创建 break-glass 运维用例。
func NewBreakGlass(d BreakGlassDeps) *BreakGlass {
	return &BreakGlass{d: d}
}

// ResolveTenant 按编码读取租户；不存在返回 ErrTenantNotFound。
func (b *BreakGlass) ResolveTenant(ctx context.Context, code string) (*Tenant, error) {
	return b.d.Tenants.GetTenantByCode(SystemContext(ctx, ActorCLI), code)
}

// ForceLogout 吊销用户的全部有效会话（发布 token.revoked），返回吊销数。在租户 tenantID 的一个事务内完成：用户行取
// FOR SHARE（与登录互斥）→ 吊销 → 审计 user.force_logged_out：目标不是平台租户时，吊销数 > 0 记一条租户内审计，并总是
// 再记一条平台租户审计；目标即平台租户时总是只记一条。用户不存在返回 ErrUserNotFound。
func (b *BreakGlass) ForceLogout(ctx context.Context, tenantID uuid.UUID, username string) (int, error) {
	ctx = SystemContext(ctx, ActorCLI)
	actor := SystemActor(ActorCLI)
	username = strings.ToLower(strings.TrimSpace(username))
	var n int
	err := b.d.Tx.InTx(ctx, tenantID, func(ctx context.Context) error {
		u, err := b.d.Users.GetUserByUsername(ctx, tenantID, username, LockShare)
		if err != nil {
			return err
		}
		ids, err := b.d.Versions.RevokeUserSessions(ctx, tenantID, u.ID, RevokeForceLogout, uuid.Nil)
		if err != nil {
			return err
		}
		n = len(ids)
		var audits []AuditEntry
		if tenantID != PlatformTenantID && n > 0 {
			audits = append(audits, userAudit(tenantID, u.ID, "force_logged_out", nil, nil, nil, actor))
		}
		audits = append(audits, userAudit(PlatformTenantID, u.ID, "force_logged_out", nil, nil, nil, actor))
		return b.d.Auditor.Record(ctx, audits...)
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// Unlock 解除用户的库内锁定并删除 Valkey 中的锁标记与失败计数（UnlockByUsername，操作者 system:iam-cli）。
// Valkey 不可用时库内已解锁，返回的错误满足 IsStateUnavailable。用户不存在返回 ErrUserNotFound。
func (b *BreakGlass) Unlock(ctx context.Context, tenantID uuid.UUID, username string) (*User, error) {
	return b.d.Unlocker.UnlockByUsername(SystemContext(ctx, ActorCLI), tenantID, username, SystemActor(ActorCLI))
}
