package biz

import (
	"context"
	"crypto/sha256"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/protocol/identity"
)

// IssueInput 是签发条件。只有专用代生成方法能设置 Generate。
type IssueInput struct {
	Target
	CSR       string
	Generate  bool
	Validity  time.Duration
	RequestID uuid.UUID
}

// caller 仅接受管理面用户与应用。租户与数据范围只来自已认证主体。
func caller(ctx context.Context) (Caller, error) {
	p, ok := principal.From(ctx)
	if !ok {
		return Caller{}, errorx.Unauthenticated(errorx.ReasonUnauthenticated, "缺少调用主体")
	}
	tid, err := uuid.Parse(p.TenantID)
	if err != nil || tid == uuid.Nil || (p.Type != principal.TypeUser && p.Type != principal.TypeApp) || p.ID == "" {
		return Caller{}, ErrDenied
	}
	return Caller{TenantID: tid, Creator: p.Type.String() + ":" + p.ID, Scope: p.DataScope, OrgIDs: p.OrgIDs}, nil
}

func (u *Usecase) prepare(ctx context.Context, in *IssueInput) (Caller, error) {
	actor, err := caller(ctx)
	if err != nil {
		return Caller{}, err
	}
	p, _ := principal.From(ctx)
	if p.HomeTenantID != "" || in.Generate && p.Type != principal.TypeUser {
		return Caller{}, ErrDenied
	}
	if in.Generate != (in.CSR == "") {
		return Caller{}, ErrCSR
	}
	if identity.ValidateProductKey(in.ProductKey) != nil || identity.ValidateDeviceName(in.DeviceName) != nil {
		return Caller{}, errorx.InvalidField("device_name", "设备标识不合法")
	}
	if in.Validity == 0 {
		in.Validity = u.d.DefaultValidity
	}
	if in.Validity < time.Hour || in.Validity > 365*24*time.Hour {
		return Caller{}, ErrValidity
	}
	return actor, u.d.Limiter.Allow(ctx, actor.TenantID)
}

// Issue 每次先核对当前设备，包括重复请求。签名和设备查询均在写事务外进行。
// 事务重试时复用本次签发结果，只有成功提交了新证书才允许交付代生成的私钥。
func (u *Usecase) Issue(ctx context.Context, in IssueInput) (*Certificate, []byte, error) {
	actor, err := u.prepare(ctx, &in)
	if err != nil {
		return nil, nil, err
	}
	device, err := u.d.Devices.Resolve(ctx, actor, in.Target)
	if err != nil {
		return nil, nil, err
	}
	if device.ID == uuid.Nil {
		return nil, nil, ErrUnavailable
	}
	if device.Disabled {
		return nil, nil, ErrDisabled
	}
	method := "issued"
	if in.Generate {
		method = "generated"
	}
	req := request(actor, in.RequestID, method, in.ProductKey, in.DeviceName, device.ID.String(),
		in.Validity.String(), in.CSR)
	if req.ID != uuid.Nil {
		var old *Certificate
		err = u.d.Tx.InSnapshot(ctx, actor.TenantID, func(ctx context.Context) error {
			var e error
			old, e = u.replay(ctx, req, false)
			return e
		})
		if err != nil {
			return nil, nil, err
		}
		if old != nil {
			return old, nil, nil
		}
	}
	at := u.d.Clock.Now().UTC().Truncate(time.Microsecond)
	c, key, err := u.d.CA.Sign(ctx, in, at)
	if err != nil {
		clear(key)
		return nil, nil, err
	}
	c.ID, c.TenantID, c.DeviceID, c.Target = u.d.IDs.New(), actor.TenantID, device.ID, in.Target
	c.CreatedAt, c.UpdatedAt, c.Revision = at, at, 1
	result, err := u.commit(ctx, req, func(ctx context.Context) (*Certificate, bool, error) {
		return c, true, u.d.Repo.Insert(ctx, c, actor.Creator)
	})
	if err != nil {
		clear(key)
		return nil, nil, err
	}
	return result, key, nil
}

func request(actor Caller, id uuid.UUID, method string, fields ...string) Request {
	return Request{
		ID: id, TenantID: actor.TenantID, Method: method, Creator: actor.Creator,
		Digest: sha256.Sum256([]byte(strings.Join(fields, "\x00"))),
	}
}

// replay 返回首次提交的公开版本。重放签发不改变库中已经吊销的状态，连接认证始终使用主库。
func (u *Usecase) replay(ctx context.Context, req Request, lock bool) (*Certificate, error) {
	id, err := u.d.Repo.Lookup(ctx, req, lock)
	if err != nil || id == uuid.Nil {
		return nil, err
	}
	if req.Method == "generated" {
		return nil, ErrConflict
	}
	c, err := u.d.Repo.Get(ctx, req.TenantID, id, false)
	if err != nil {
		return nil, err
	}
	if req.Method == "issued" {
		c.RevokedAt, c.UpdatedAt, c.Revision = nil, c.CreatedAt, 1
	}
	return c, nil
}

type change func(context.Context) (*Certificate, bool, error)

// commit 在租户事务中重新检查并锁定去重键。只有首次实际变更才写审计和事件。
func (u *Usecase) commit(ctx context.Context, req Request, apply change) (*Certificate, error) {
	var result *Certificate
	err := u.d.Tx.InTx(ctx, req.TenantID, func(ctx context.Context) error {
		if req.ID != uuid.Nil {
			old, err := u.replay(ctx, req, true)
			if err != nil {
				return err
			}
			if old != nil {
				result = old
				return nil
			}
		}
		c, changed, err := apply(ctx)
		if err != nil {
			return err
		}
		if changed {
			if err := u.d.Journal.Record(ctx, req.Method, c); err != nil {
				return err
			}
		}
		result = c
		if req.ID == uuid.Nil {
			return nil
		}
		return u.d.Repo.Remember(ctx, req, c.ID)
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// Revoke 在取得行锁后比较版本。同一个请求 ID 重放优先于旧版本比较。
func (u *Usecase) Revoke(ctx context.Context, id uuid.UUID, revision int64, requestID uuid.UUID) (*Certificate, error) {
	current, err := u.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	actor, err := caller(ctx)
	if err != nil {
		return nil, err
	}
	req := request(actor, requestID, "revoked", current.ID.String(), strconv.FormatInt(revision, 10))
	return u.commit(ctx, req, func(ctx context.Context) (*Certificate, bool, error) {
		c, err := u.d.Repo.Get(ctx, actor.TenantID, id, true)
		if err != nil {
			return nil, false, err
		}
		if revision != 0 && revision != c.Revision {
			return nil, false, ErrConflict
		}
		if c.RevokedAt != nil {
			return c, false, nil
		}
		now := u.d.Clock.Now().UTC().Truncate(time.Microsecond)
		c.RevokedAt, c.UpdatedAt, c.Revision = &now, now, c.Revision+1
		return c, true, u.d.Repo.Revoke(ctx, c, actor.Creator)
	})
}
