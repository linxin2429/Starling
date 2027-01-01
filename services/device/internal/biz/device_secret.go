package biz

import (
	"context"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/principal"
)

// 密钥的重置与查看（设计 D3、第 6.3 节）。密钥操作限额按设备数计，单台与批量的查看、重置共用，在任何解密与写入之前判定；
// 查看只允许用户主体且拒绝平台管理员代租户操作的主体（D18），先在事务外解密、再提交审计、最后返回明文。

// 审计动作（D17）。
const (
	actionSecretReset    = "secret_reset"
	actionSecretRevealed = "secret_revealed"
)

// ResetSecret 重置 deviceSecret：扣减 1 台的密钥限额 → 事务外生成并加密新值（失败返回 UNAVAILABLE，没有写入）→ 事务内 FOR UPDATE（可见性与 etag）、覆盖
// 密文、credential_revision 与 revision 加 1，发布 device.changed（CHANGE_SECRET_RESET）与 device.access_revoked
// （REASON_CREDENTIAL_RESET），写审计 secret_reset（前后值只含凭证版本）。提交后返回设备与新值明文；旧值立即失效。
func (uc *DeviceUsecase) ResetSecret(ctx context.Context, tenantID, id uuid.UUID, expectedRevision int64,
) (*CreatedDevice, error) {
	if err := uc.d.SecretLimiter.AllowN(ctx, tenantID, 1); err != nil {
		return nil, err
	}
	scope, err := uc.callerScope(ctx)
	if err != nil {
		return nil, err
	}
	secret := uc.d.Secrets.Generate()
	sealed, err := uc.d.Secrets.Seal(ctx, tenantID, id, secret)
	if err != nil {
		return nil, ErrUnavailable.WithCause(err)
	}
	var out *Device
	err = uc.d.Tx.InTx(ctx, tenantID, func(ctx context.Context) error {
		cur, err := uc.lockForWrite(ctx, tenantID, id, scope, expectedRevision, LockUpdate)
		if err != nil {
			return err
		}
		updated, err := uc.d.Devices.UpdateSecret(ctx, tenantID, id, sealed)
		if err != nil {
			return err
		}
		updated.Connectivity = cur.Connectivity
		updated.keepGateway(cur)
		out = updated
		err = uc.d.Events.Publish(ctx, changedEvent(updated, ChangeSecretReset),
			revokedEvent(updated, RevokeCredentialReset))
		if err != nil {
			return err
		}
		entry := deviceAudit(updated, actionSecretReset)
		entry.Old = &DeviceSecretAudit{CredentialRevision: cur.CredentialRevision}
		entry.New = &DeviceSecretAudit{CredentialRevision: updated.CredentialRevision}
		return uc.d.Auditor.Record(ctx, entry)
	})
	if err != nil {
		return nil, err
	}
	out.filterGateway(scope)
	uc.d.Metrics.SecretOperations(SecretOpReset, 1)
	return &CreatedDevice{Device: out, Secret: secret}, nil
}

// RevealSecret 查看一台设备的 deviceSecret（语义同 BatchRevealSecrets）。
func (uc *DeviceUsecase) RevealSecret(ctx context.Context, tenantID, id uuid.UUID) (string, error) {
	if err := revealAllowed(ctx); err != nil {
		return "", err
	}
	out, err := uc.reveal(ctx, tenantID, []uuid.UUID{id})
	if err != nil {
		return "", err
	}
	return out[0].Secret, nil
}

// BatchRevealSecrets 批量查看 deviceSecret（1～500 台，ID 不重复）：只允许不代租户的用户主体 → 按租户限流（请求次数）→
// 密钥限额按台数扣减 → 只读事务读取密文（任一设备不可见时整体返回 DEVICE_NOT_FOUND，metadata device 为请求顺序中第一个
// 不可见的设备，没有任何审计）→ 事务外逐台解密（失败返回 UNAVAILABLE，没有写入）→ 事务内每台一条审计 secret_revealed，
// 提交成功后才返回明文（提交失败返回 UNAVAILABLE 且不返回明文）。结果按请求顺序。
func (uc *DeviceUsecase) BatchRevealSecrets(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID,
) ([]RevealedSecret, error) {
	if err := revealAllowed(ctx); err != nil {
		return nil, err
	}
	if err := uc.d.BatchLimiter.AllowN(ctx, tenantID, 1); err != nil {
		return nil, err
	}
	return uc.reveal(ctx, tenantID, ids)
}

// revealAllowed 只允许不代租户的用户主体查看密钥（应用主体由鉴权拒绝，这里再判定一次；代租户主体 HomeTenantID 非空）。
func revealAllowed(ctx context.Context) error {
	p, ok := principal.From(ctx)
	if !ok || p.Type != principal.TypeUser || p.HomeTenantID != "" {
		return ErrPermissionDenied.WithMetadata("check", "reveal_secret")
	}
	return nil
}

func (uc *DeviceUsecase) reveal(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID) ([]RevealedSecret, error) {
	if err := uc.d.SecretLimiter.AllowN(ctx, tenantID, len(ids)); err != nil {
		return nil, err
	}
	scope, err := uc.callerScope(ctx)
	if err != nil {
		return nil, err
	}
	records := make(map[uuid.UUID]DeviceSecretRecord, len(ids))
	err = uc.d.Tx.InReadOnly(ctx, tenantID, func(ctx context.Context) error {
		found, err := uc.d.Devices.GetSecrets(ctx, tenantID, ids)
		if err != nil {
			return err
		}
		for _, r := range found {
			records[r.Device.ID] = r
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	out := make([]RevealedSecret, len(ids))
	for i, id := range ids {
		r, ok := records[id]
		if !ok || !Visible(scope, r.Device.Owner()) {
			return nil, deviceNotFound(id)
		}
		out[i].Device = r.Device
	}
	for i := range out {
		d := out[i].Device
		if out[i].Secret, err = uc.d.Secrets.Open(ctx, tenantID, d.ID, records[d.ID].Sealed); err != nil {
			return nil, ErrUnavailable.WithCause(err)
		}
	}
	err = uc.d.Tx.InTx(ctx, tenantID, func(ctx context.Context) error {
		entries := make([]AuditEntry, len(out))
		for i, r := range out {
			entries[i] = deviceAudit(r.Device, actionSecretRevealed)
			summary := &DeviceSecretAudit{CredentialRevision: r.Device.CredentialRevision}
			entries[i].Old, entries[i].New, entries[i].ChangedFields = summary, summary, []string{}
		}
		return uc.d.Auditor.Record(ctx, entries...)
	})
	if err != nil {
		return nil, ErrUnavailable.WithCause(err)
	}
	uc.d.Metrics.SecretOperations(SecretOpReveal, len(out))
	return out, nil
}
