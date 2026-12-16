package biz

import (
	"context"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/protocol/identity"
)

// Get 按当前数据范围检查历史绑定。只有租户全量范围可以管理已删除设备遗留的证书。
func (u *Usecase) Get(ctx context.Context, id uuid.UUID) (*Certificate, error) {
	a, err := caller(ctx)
	if err != nil {
		return nil, err
	}
	var c *Certificate
	err = u.d.Tx.InSnapshot(ctx, a.TenantID, func(ctx context.Context) error {
		var e error
		c, e = u.d.Repo.Get(ctx, a.TenantID, id, false)
		return e
	})
	if err != nil {
		return nil, err
	}
	if a.Scope != principal.ScopeAll {
		d, err := u.d.Devices.Resolve(ctx, a, c.Target)
		if errors.Is(err, ErrDeviceNotFound) {
			return nil, ErrNotFound
		}
		if err != nil {
			return nil, err
		}
		if d.ID != c.DeviceID {
			return nil, ErrNotFound
		}
	}
	return c, nil
}

// ListInput 表示管理面传入的筛选和排序。
type ListInput struct {
	Target *Target
	Desc   bool
	Page   pagination.Request
}

// Page 为授权后的证书页。
type Page struct {
	Certificates []Certificate
	Total        int32
	Next         string
}

// List 对非 ALL 主体只接受成对的产品和设备等值条件。
// 每一页都重新调用 device 核对范围，令牌绑定设备 ID，避免跨同名设备复用。
func (u *Usecase) List(ctx context.Context, in ListInput) (*Page, error) {
	a, err := caller(ctx)
	if err != nil {
		return nil, err
	}
	if in.Page.PageToken != "" && in.Page.Skip != 0 {
		return nil, errorx.InvalidField("skip", "不能与 page_token 同用")
	}
	if in.Target == nil && a.Scope != principal.ScopeAll {
		return nil, ErrDenied
	}
	q := Query{TenantID: a.TenantID, Desc: in.Desc}
	var cn string
	if in.Target != nil {
		if identity.ValidateProductKey(in.Target.ProductKey) != nil ||
			identity.ValidateDeviceName(in.Target.DeviceName) != nil {
			return nil, listing.InvalidFilter("设备标识无效")
		}
		device, err := u.d.Devices.Resolve(ctx, a, *in.Target)
		if errors.Is(err, ErrDeviceNotFound) {
			return &Page{}, nil
		}
		if err != nil {
			return nil, err
		}
		if device.ID == uuid.Nil {
			return nil, ErrUnavailable
		}
		q.DeviceID = device.ID
		cn = identity.ClientID(in.Target.ProductKey, in.Target.DeviceName)
	}
	return u.page(ctx, q, in.Page, cn)
}

func (u *Usecase) page(ctx context.Context, q Query, req pagination.Request, cn string) (*Page, error) {
	hash := pagination.FilterHash("deviceCertificates", q.TenantID.String(), q.DeviceID.String(), cn,
		strconv.FormatBool(q.Desc))
	pos, err := u.d.Pager.Resolve(req, hash)
	if err != nil {
		return nil, err
	}
	if err := q.seek(pos); err != nil {
		return nil, err
	}
	var page Page
	err = u.d.Tx.InSnapshot(ctx, q.TenantID, func(ctx context.Context) error {
		var e error
		page.Certificates, page.Total, e = u.d.Repo.List(ctx, q)
		return e
	})
	if err != nil {
		return nil, err
	}
	if pos.HasMore(len(page.Certificates)) {
		page.Certificates = pagination.Trim(pos, page.Certificates)
		last := page.Certificates[len(page.Certificates)-1]
		key := []string{last.CreatedAt.UTC().Format(time.RFC3339Nano), last.ID.String()}
		page.Next, err = u.d.Pager.NextKeyset(true, key, hash)
		if err != nil {
			return nil, err
		}
	}
	return &page, nil
}

func (q *Query) seek(pos pagination.Position) error {
	q.Limit, q.Offset = pos.FetchSize(), pos.Offset
	if len(pos.Keyset) == 0 {
		return nil
	}
	if len(pos.Keyset) != 2 {
		return pagination.ErrInvalidPageToken
	}
	t, err := time.Parse(time.RFC3339Nano, pos.Keyset[0])
	if err != nil {
		return pagination.ErrInvalidPageToken
	}
	id, err := uuid.Parse(pos.Keyset[1])
	if err != nil || id == uuid.Nil {
		return pagination.ErrInvalidPageToken
	}
	q.AfterTime, q.AfterID = t, id
	return nil
}

// Binding 在主库读取当前有效绑定。内部接口也显式要求 connector 身份。
func (u *Usecase) Binding(ctx context.Context, tenant uuid.UUID, fp string) (*Binding, error) {
	if !connector(ctx) {
		return nil, ErrDenied
	}
	if tenant == uuid.Nil {
		return nil, errorx.InvalidField("tenant_id", "需要非零租户 ID")
	}
	if _, err := hex.DecodeString(fp); err != nil || len(fp) != 64 || strings.ToLower(fp) != fp {
		return nil, errorx.InvalidField("fingerprint_sha256", "需要小写 SHA-256 指纹")
	}
	var b *Binding
	err := u.d.Tx.InSnapshot(ctx, tenant, func(ctx context.Context) error {
		var e error
		b, e = u.d.Repo.Binding(ctx, tenant, fp, u.d.Clock.Now().UTC())
		return e
	})
	if err != nil {
		return nil, err
	}
	return b, nil
}

// RevocationList 按签发者获取完整列表。禁止空 ID 回退至当前 CA。
func (u *Usecase) RevocationList(ctx context.Context, issuer uuid.UUID) (*CRL, error) {
	if !connector(ctx) {
		return nil, ErrDenied
	}
	if issuer == uuid.Nil {
		return nil, ErrIssuer
	}
	return u.d.CA.RevocationList(ctx, issuer)
}

func connector(ctx context.Context) bool {
	p, ok := principal.From(ctx)
	return ok && p.IsService() && p.ID == "connector" && p.TenantID == ""
}
