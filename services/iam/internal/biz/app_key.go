package biz

import (
	"context"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/listing"
)

// 本文件实现访问密钥的用例（设计文档第 7.4、8.3、9.4 节，T5）。
//
// 读操作（GetAccessKey、ListAccessKeys）在只读快照中要求应用可见；写操作（CreateAccessKey、RotateAccessKey、
// DeleteAccessKey）以应用行串行，吊销前先锁租户设置行（每应用有效密钥上限依赖该串行），并要求应用可被调用方全量管理（签发凭据等于交出应用的
// 全部权限）。SK 的加密可能调用 KMS，一律在事务之外、业务判定之前完成（PG-43）；SK 明文只出现在签发响应中。

// auditEntityAccessKey 是访问密钥审计的实体（subject audit.iam.access_key.<action>）。
const auditEntityAccessKey = "access_key"

// AccessKeyView 是用例返回的访问密钥（也作为审计值）。Key.SecretCipher 恒为 nil。
type AccessKeyView struct {
	Key *AccessKey
	// Expired 为读取时是否已过期（state = STATE_EXPIRED）。
	Expired bool
	// Secret 为 SK 明文，只在 CreateAccessKey / RotateAccessKey 的返回值中非空；审计值中恒为空。
	Secret string
}

// AccessKeyCreate 是 CreateAccessKey 的输入（ExpireAt 与 TTL 至多一个；都为 nil 表示长期有效）。
type AccessKeyCreate struct {
	AppID    uuid.UUID
	ExpireAt *time.Time
	TTL      *time.Duration
}

// AccessKeyRotation 是 RotateAccessKey 的结果。
type AccessKeyRotation struct {
	// New 为新密钥（含一次性 SK）。
	New *AccessKeyView
	// Old 为轮换后的旧密钥（过期时间已缩短为宽限期结束时间，原过期时间更早时保持原值）。
	Old *AccessKeyView
}

// keyView 返回访问密钥的视图：清空密文，按当前时间计算是否过期；secret 只在签发时非空。
func (uc *AppUsecase) keyView(k *AccessKey, secret string) *AccessKeyView {
	c := *k
	c.SecretCipher = nil
	return &AccessKeyView{Key: &c, Expired: !k.Valid(uc.d.Clock.Now()), Secret: secret}
}

// accessKeyResourceName 返回访问密钥的资源名 apps/<应用>/accessKeys/<ID>。
func accessKeyResourceName(appID, id uuid.UUID) string {
	return "apps/" + appID.String() + "/accessKeys/" + id.String()
}

// accessKeyAudit 构造一条访问密钥审计；before / after 为 nil 表示无前值 / 后值（不赋类型化的 nil）。
func accessKeyAudit(tid uuid.UUID, k *AccessKey, action string, before, after *AccessKeyView, changed []string,
) AuditEntry {
	e := AuditEntry{
		TenantID: tid, Entity: auditEntityAccessKey, Action: action, ResourceType: AccessKeyResourceType,
		ResourceName: accessKeyResourceName(k.AppID, k.ID), ChangedFields: changed,
	}
	if before != nil {
		e.Old = before
	}
	if after != nil {
		e.New = after
	}
	return e
}

// accessKeyLimitExceeded 返回有效密钥超过上限的错误（metadata limit）。
func accessKeyLimitExceeded() error {
	return ErrAccessKeyLimit.WithMetadata("limit", strconv.Itoa(MaxValidAccessKeys))
}

// GetAccessKey 读取应用的一个访问密钥（GetAccessKey，不含 SK）：应用不可见返回 APP_NOT_FOUND，密钥不存在或不属于
// 该应用返回 ACCESS_KEY_NOT_FOUND。
func (uc *AppUsecase) GetAccessKey(ctx context.Context, appID, id uuid.UUID) (*AccessKeyView, error) {
	c, err := uc.begin(ctx)
	if err != nil {
		return nil, err
	}
	var out *AccessKeyView
	err = uc.d.Tx.InSnapshot(ctx, c.TenantID(), func(ctx context.Context) error {
		if _, err := uc.loadVisibleApp(ctx, c, appID); err != nil {
			return err
		}
		k, err := uc.d.Keys.GetAccessKey(ctx, c.TenantID(), appID, id, LockNone)
		if err != nil {
			return err
		}
		out = uc.keyView(k, "")
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ListAccessKeys 列出应用的访问密钥（ListAccessKeys，不含 SK）：含已过期、尚未清理的密钥，按创建时间倒序；
// page 由 service 解析（多取 1 条判断下一页）。应用不可见返回 APP_NOT_FOUND。
func (uc *AppUsecase) ListAccessKeys(ctx context.Context, appID uuid.UUID, page listing.Page,
) ([]*AccessKeyView, error) {
	c, err := uc.begin(ctx)
	if err != nil {
		return nil, err
	}
	var out []*AccessKeyView
	err = uc.d.Tx.InSnapshot(ctx, c.TenantID(), func(ctx context.Context) error {
		if _, err := uc.loadVisibleApp(ctx, c, appID); err != nil {
			return err
		}
		keys, err := uc.d.Keys.ListAccessKeys(ctx, c.TenantID(), appID, page)
		if err != nil {
			return err
		}
		out = make([]*AccessKeyView, len(keys))
		for i, k := range keys {
			out[i] = uc.keyView(k, "")
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// accessKeyExpiry 校验 CreateAccessKey 的有效期并换算过期时间（纯校验）：expire_time 与 ttl 至多一个；ttl 换算为
// now + ttl；过期时间须晚于 now 且不晚于 now + MaxAccessKeyLifetime；都不给返回 nil（长期有效）。
func accessKeyExpiry(in AccessKeyCreate, now time.Time) (*time.Time, error) {
	switch {
	case in.ExpireAt != nil && in.TTL != nil:
		return nil, InvalidField("access_key.ttl", "与 expire_time 二选一")
	case in.TTL != nil:
		if *in.TTL <= 0 || *in.TTL > MaxAccessKeyLifetime {
			return nil, InvalidField("access_key.ttl", "须大于 0 且不超过 3 年")
		}
		at := now.Add(*in.TTL)
		return &at, nil
	case in.ExpireAt != nil:
		if !in.ExpireAt.After(now) || in.ExpireAt.After(now.Add(MaxAccessKeyLifetime)) {
			return nil, InvalidField("access_key.expire_time", "须晚于当前时间且不超过 3 年")
		}
		at := *in.ExpireAt
		return &at, nil
	default:
		return nil, nil //nolint:nilnil // 长期有效
	}
}

// newSealedKey 生成新密钥的 ID、AK 与 SK 并加密 SK，返回未落库的密钥（时间与操作者由事务内填写）与 SK 明文。
// 必须在事务之外调用（SealSecret 可能调用 KMS）；加密失败原样返回（错误信息不含 SK）。
func (uc *AppUsecase) newSealedKey(ctx context.Context, tid, appID uuid.UUID) (*AccessKey, string, error) {
	id := uc.d.IDs.New()
	ak, secret := uc.d.Credentials.NewCredentials(tid)
	cipher, version, err := uc.d.Sealer.SealSecret(ctx, tid, id, secret)
	if err != nil {
		return nil, "", err
	}
	actor := CreatedBy(ctx)
	return &AccessKey{
		ID: id, TenantID: tid, AppID: appID, AccessKeyID: ak, SecretCipher: cipher, KeyVersion: version,
		CreatedBy: actor, UpdatedBy: actor,
	}, secret, nil
}

// lockIssuableApp 锁定应用行并要求可全量管理、应用有效（签发与轮换的公共前置）。
func (uc *AppUsecase) lockIssuableApp(ctx context.Context, c *Caller, appID uuid.UUID) error {
	st, err := uc.lockManagedApp(ctx, c, appID, ManageFull)
	if err != nil {
		return err
	}
	if st.app.State != AppStateActive {
		return ErrAppDisabled.WithMetadata("app_id", appID.String())
	}
	return nil
}

// insertKey 以事务内的当前时间写入新密钥并审计 access_key.created（审计值不含 SK 与密文）。
func (uc *AppUsecase) insertKey(ctx context.Context, k *AccessKey, now time.Time) error {
	k.CreatedAt, k.UpdatedAt = now, now
	if err := uc.d.Keys.InsertAccessKey(ctx, k); err != nil {
		return err
	}
	return uc.d.Auditor.Record(ctx, accessKeyAudit(k.TenantID, k, "created", nil, uc.keyView(k, ""), nil))
}

// CreateAccessKey 为应用签发访问密钥（CreateAccessKey）：返回值含一次性 SK。先校验有效期、在事务外生成并加密
// 凭据，再在事务内锁应用行，要求可全量管理、应用有效、有效密钥少于 MaxValidAccessKeys。不发布事件（新密钥不可能在
// apigw 的缓存中）。
func (uc *AppUsecase) CreateAccessKey(ctx context.Context, in AccessKeyCreate) (*AccessKeyView, error) {
	c, err := uc.begin(ctx)
	if err != nil {
		return nil, err
	}
	tid := c.TenantID()
	expire, err := accessKeyExpiry(in, uc.d.Clock.Now())
	if err != nil {
		return nil, err
	}
	key, secret, err := uc.newSealedKey(ctx, tid, in.AppID)
	if err != nil {
		return nil, err
	}
	key.ExpireAt = expire
	err = uc.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		if err := uc.lockIssuableApp(ctx, c, in.AppID); err != nil {
			return err
		}
		now := uc.d.Clock.Now()
		n, err := uc.d.Keys.CountValidAccessKeys(ctx, tid, in.AppID, now)
		if err != nil {
			return err
		}
		if n >= MaxValidAccessKeys {
			return accessKeyLimitExceeded()
		}
		return uc.insertKey(ctx, key, now)
	})
	if err != nil {
		return nil, err
	}
	return uc.keyView(key, secret), nil
}

// DeleteAccessKey 删除（吊销）应用的一个访问密钥（DeleteAccessKey）：要求应用可全量管理，不要求应用有效；
// 发布 app.changed（ACCESS_KEY_DELETED，被删除的 AK）并审计。
func (uc *AppUsecase) DeleteAccessKey(ctx context.Context, appID, id uuid.UUID) error {
	c, err := uc.begin(ctx)
	if err != nil {
		return err
	}
	tid := c.TenantID()
	return uc.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		if _, err := uc.d.Versions.LockTenant(ctx, tid); err != nil {
			return err
		}
		if _, err := uc.lockManagedApp(ctx, c, appID, ManageFull); err != nil {
			return err
		}
		k, err := uc.d.Keys.DeleteAccessKey(ctx, tid, appID, id)
		if err != nil {
			return err
		}
		if err := uc.d.Versions.invalidate(ctx, uc.d.Auditor, tid, EpochApp, appID, "access_key_revoked"); err != nil {
			return err
		}
		if err := uc.publishApp(ctx, tid, appID, AppAccessKeyDeleted, []string{k.AccessKeyID}); err != nil {
			return err
		}
		return uc.d.Auditor.Record(ctx, accessKeyAudit(tid, k, "deleted", uc.keyView(k, ""), nil, nil))
	})
}

// rotationPlan 是一次轮换对旧密钥的处理。
type rotationPlan struct {
	// oldEnd 为旧密钥轮换后的过期时间。
	oldEnd time.Time
	// shorten 为是否需要更新旧密钥的过期时间（原过期时间不晚于宽限期结束时间时不更新）。
	shorten bool
}

// planRotation 计算旧密钥轮换后的过期时间（只缩短、不延长），并判定轮换后有效密钥数不超过上限：
// 现有有效数（含旧密钥）+ 1（新密钥）−（旧密钥在 now 时已失效则减 1）。
func (uc *AppUsecase) planRotation(ctx context.Context, old *AccessKey, grace time.Duration, now time.Time,
) (rotationPlan, error) {
	graceEnd := now.Add(grace)
	p := rotationPlan{oldEnd: graceEnd, shorten: true}
	if old.ExpireAt != nil && !old.ExpireAt.After(graceEnd) {
		p = rotationPlan{oldEnd: *old.ExpireAt}
	}
	n, err := uc.d.Keys.CountValidAccessKeys(ctx, old.TenantID, old.AppID, now)
	if err != nil {
		return rotationPlan{}, err
	}
	after := n + 1
	if !p.oldEnd.After(now) {
		after--
	}
	if after > MaxValidAccessKeys {
		return rotationPlan{}, accessKeyLimitExceeded()
	}
	return p, nil
}

// RotateAccessKey 轮换访问密钥（RotateAccessKey）：新密钥长期有效（返回值含一次性 SK），旧密钥的过期时间缩短为
// now + grace（grace 为 nil 时取 DefaultRotateGracePeriod，0 表示立即失效）。旧密钥已过期、不存在或不属于该应用返回
// ACCESS_KEY_NOT_FOUND；应用已禁用返回 APP_DISABLED；轮换后有效密钥超过上限返回 ACCESS_KEY_LIMIT_EXCEEDED。
func (uc *AppUsecase) RotateAccessKey(ctx context.Context, appID, id uuid.UUID, grace *time.Duration,
) (*AccessKeyRotation, error) {
	c, err := uc.begin(ctx)
	if err != nil {
		return nil, err
	}
	g := DefaultRotateGracePeriod
	if grace != nil {
		g = *grace
	}
	if g < 0 || g > MaxRotateGracePeriod {
		return nil, InvalidField("grace_period", "须为 0～7 天")
	}
	tid := c.TenantID()
	key, secret, err := uc.newSealedKey(ctx, tid, appID)
	if err != nil {
		return nil, err
	}
	var old *AccessKey
	err = uc.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		var err error
		old, err = uc.rotate(ctx, c, id, key, g)
		return err
	})
	if err != nil {
		return nil, err
	}
	return &AccessKeyRotation{New: uc.keyView(key, secret), Old: uc.keyView(old, "")}, nil
}

// rotate 在事务内执行轮换：锁应用行并判定（可全量管理、应用有效）→ 锁旧密钥并要求有效 → 计划 → 缩短旧密钥（发布
// ACCESS_KEY_ROTATED、审计 access_key.rotated）→ 写入新密钥（审计 access_key.created）。返回轮换后的旧密钥。
func (uc *AppUsecase) rotate(ctx context.Context, c *Caller, id uuid.UUID, key *AccessKey, grace time.Duration,
) (*AccessKey, error) {
	tid, appID := key.TenantID, key.AppID
	if err := uc.lockIssuableApp(ctx, c, appID); err != nil {
		return nil, err
	}
	old, err := uc.d.Keys.GetAccessKey(ctx, tid, appID, id, LockUpdate)
	if err != nil {
		return nil, err
	}
	now := uc.d.Clock.Now()
	if !old.Valid(now) {
		return nil, ErrAccessKeyNotFound
	}
	p, err := uc.planRotation(ctx, old, grace, now)
	if err != nil {
		return nil, err
	}
	if p.shorten {
		updated, err := uc.d.Keys.SetAccessKeyExpiry(ctx, tid, id, p.oldEnd)
		if err != nil {
			return nil, err
		}
		if err := uc.publishApp(ctx, tid, appID, AppAccessKeyRotated, []string{old.AccessKeyID}); err != nil {
			return nil, err
		}
		entry := accessKeyAudit(tid, old, "rotated", uc.keyView(old, ""), uc.keyView(updated, ""),
			[]string{"expire_time"})
		if err := uc.d.Auditor.Record(ctx, entry); err != nil {
			return nil, err
		}
		old = updated
	}
	if err := uc.insertKey(ctx, key, now); err != nil {
		return nil, err
	}
	return old, nil
}
