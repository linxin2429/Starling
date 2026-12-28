// Package rollup 管理租户小时与日汇总策略、计划连续前缀、候选代和已发布结果。
package rollup

import (
	"context"
	"errors"
	"hash/fnv"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// InternalGate 核对当前部署允许自动计算的租户。停用、只读查询和在途结果核销独立于此名单。
type InternalGate func(uuid.UUID) bool

func (g InternalGate) includes(tenant uuid.UUID) bool {
	return g != nil && tenant != uuid.Nil && g(tenant)
}

// 仅在并发收回准入时中断未提交工作。租约自然到期后可继续，不更改原授权或累计重试次数。
var errPaused = errors.New("租户汇总已暂停")

// 策略实际执行状态与期望开关独立，暂停不自动恢复权限。
const (
	Disabled  = "disabled"
	Enabling  = "enabling"
	Active    = "active"
	Suspended = "suspended"
)

// Policy 是可返回给用户的安全元数据。
type Policy struct {
	ID, ProductID                                              uuid.UUID
	Paths                                                      []string
	Enabled                                                    bool
	State, ErrorReason                                         string
	Revision, SeriesCount, GapCount                            int64
	CreatedAt, UpdatedAt, HourStart, DayStart, LastPublishTime time.Time
}

// Plan 是后台每次运行前需复核的持久计划。
type Plan struct {
	Policy
	Grant                   grant.Snapshot
	ScheduleID              uuid.UUID
	ProductKey, CountToken  string
	DeviceCount             int64
	HourThrough, DayThrough time.Time
}

// Reserved 表示正占用该租户启用策略名额。
func (p Policy) Reserved() bool { return p.State == Active || p.State == Enabling }

// Change 已将 PATCH 掩码展开为显式变更。未指定的字段保留。
type Change struct {
	ID, ProductID            uuid.UUID
	Paths                    []string
	Enabled                  bool
	ReplacePaths, SetEnabled bool
	ExpectedRevision         int64
}

// Input 是经主库和目录核实的请求内容。
type Input struct {
	Change
	Grant   grant.Snapshot
	Request grant.Request
	Key     string
}

// Repository 通过同一事务更新启用配额、策略、计划、审计和幂等结果。
type Repository interface {
	GetPolicy(context.Context, uuid.UUID, uuid.UUID) (Policy, error)
	ListPolicies(context.Context, uuid.UUID, listing.Query) ([]Policy, int64, error)
	ChangePolicy(context.Context, Input) (Policy, error)
}

// Catalog 由产品服务提供当前 product_key 和物模型目录。
type Catalog interface {
	Product(context.Context, uuid.UUID, uuid.UUID) (string, schema.Directory, error)
}

// Policies 暴露授权和配置的管理入口。
type Policies struct {
	Internal InternalGate
	Access   grant.Service
	Products Catalog
	Store    Repository
}

// Authorize 拒绝以代租户管理员临时身份启动长期授权。停用时仍允许仅持有变更权限的本租户用户操作。
func (s Policies) Authorize(ctx context.Context, verb string, regrant bool) (grant.Snapshot, error) {
	codes := []string{"data:rollupPolicy:" + verb}
	if regrant {
		codes = append(codes, grant.Property, grant.Device)
	}
	g, err := grant.Caller(ctx, codes, verb != "read")
	if err != nil {
		return grant.Snapshot{}, err
	}
	if g.Type != principal.TypeUser {
		return grant.Snapshot{}, biz.ErrPermissionDenied
	}
	g, err = s.Access.Check(ctx, "policy", g)
	if err != nil {
		return grant.Snapshot{}, err
	}
	if !g.All() || regrant && !s.Internal.includes(g.TenantID) {
		return grant.Snapshot{}, biz.ErrPermissionDenied
	}
	return g, nil
}

// Fields 在受控物模型目录中解析数值路径，SQL 不使用客户端原始标识。
func Fields(dir schema.Directory, paths []string) ([]schema.Field, error) {
	if err := analytics.ValidateKeys(paths, 10); err != nil {
		return nil, err
	}
	out := make([]schema.Field, len(paths))
	for i, p := range paths {
		f, err := query.ResolveColumn(dir, p, []query.Function{query.Sum}, query.None)
		if err != nil {
			return nil, err
		}
		out[i] = f
	}
	return out, nil
}

// Change 校验创建或变更。是否改变产品由持锁时的最终行校验。
func (s Policies) Change(ctx context.Context, id uuid.UUID, c Change) (Policy, error) {
	verb := "update"
	if c.ID == uuid.Nil {
		verb = "create"
	}
	regrant := verb == "create" || c.ReplacePaths || c.SetEnabled && c.Enabled
	g, err := s.Authorize(ctx, verb, regrant)
	if err != nil {
		return Policy{}, err
	}
	if !c.SetEnabled && !c.ReplacePaths {
		return Policy{}, errorx.InvalidField("update_mask", "没有可更新项")
	}
	if c.ReplacePaths {
		c.Paths = slices.Clone(c.Paths)
		slices.Sort(c.Paths)
		if err := analytics.ValidateKeys(c.Paths, 10); err != nil {
			return Policy{}, err
		}
	}
	req, err := grant.NewRequest(g, verb+"_policy", id, c)
	if err != nil {
		return Policy{}, err
	}
	in := Input{Change: c, Grant: g, Request: req}
	if regrant {
		if err := s.validateProduct(ctx, &in); err != nil {
			return Policy{}, err
		}
		if !s.Internal.includes(g.TenantID) {
			return Policy{}, biz.ErrPermissionDenied
		}
	}
	return s.Store.ChangePolicy(ctx, in)
}

func (s Policies) validateProduct(ctx context.Context, in *Input) error {
	paths := in.Paths
	if in.ID != uuid.Nil {
		old, err := s.Store.GetPolicy(ctx, in.Grant.TenantID, in.ID)
		if err != nil {
			return err
		}
		if in.ProductID != uuid.Nil && in.ProductID != old.ProductID {
			return errorx.InvalidField("product", "不能更换策略产品")
		}
		in.ProductID = old.ProductID
		if !in.ReplacePaths {
			paths = old.Paths
		}
	}
	if in.ProductID == uuid.Nil {
		return errorx.InvalidField("product", "产品不能为空")
	}
	k, d, err := s.Products.Product(ctx, in.Grant.TenantID, in.ProductID)
	if err != nil {
		return err
	}
	if k == "" {
		return biz.ErrPropertyNotFound
	}
	if _, err = Fields(d, paths); err != nil {
		return err
	}
	in.Key = k
	return nil
}

// Minute 以 UUID 原始字节确定计划分钟，永不依赖字符串格式。
func Minute(tenant uuid.UUID) int {
	h := fnv.New32a()
	_, _ = h.Write(tenant[:])
	return 5 + int(h.Sum32()%50)
}

// Boundary 取不早于生效时刻的完整 UTC 小时或日边界。
func Boundary(t time.Time, d time.Duration) time.Time {
	start := t.UTC().Truncate(d)
	if start.Before(t) {
		return start.Add(d)
	}
	return start
}
