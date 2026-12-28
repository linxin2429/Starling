package sink

import (
	"bytes"
	"context"
	"crypto/sha256"
	"reflect"
	"strings"
	"time"
	"unicode/utf8"
	"uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 控制面动作同时用作审计动词。编辑、试连、激活和发布分别鉴权。
const (
	Create    = "created"
	Edit      = "updated"
	Delete    = "deleted"
	Stage     = "credential_staged"
	Activate  = "credential_activated"
	Revoke    = "credential_revoked"
	Test      = "test_requested"
	Publish   = "published"
	Enable    = "enabled"
	Disable   = "disabled"
	Reset     = "circuit_reset"
	Reconcile = "reconciliation_requested"
)

// 生命周期状态。
const (
	Draft    = "DRAFT"
	Active   = "ACTIVE"
	Disabled = "DISABLED"
	Deleted  = "DELETED"
)

// Target 表示同时带有草稿及发布配置的管理对象。
type Target struct {
	ID, DisplayName, State, Owner                 string
	Revision, ActiveRevision, DraftRevision       int64
	SendEpoch, LatestCredential, ActiveCredential int64
	ApprovedRoute, ApprovedPolicy                 int64
	Created, Updated, Rotated                     time.Time
	Circuit                                       string
	Published, Candidate                          *Destination
}

// Config 返回指定修订。已被替换的草稿不能复用旧测试。
func (t *Target) Config(rev int64) *Destination {
	switch {
	case rev <= 0:
		return nil
	case rev == t.DraftRevision:
		return t.Candidate
	case rev == t.ActiveRevision:
		return t.Published
	default:
		return nil
	}
}

// Visible 返回管理接口暴露的配置。草稿优先，二者均不含凭据。
func (t *Target) Visible() *Destination {
	if t.Candidate != nil {
		return t.Candidate
	}
	return t.Published
}

// Actor 从认证上下文派生，调用者不能指定目标租户和可见性。
type Actor struct {
	Tenant, User string
	All          bool
}

// User 提取可读或可管理目标的直接用户。非 ALL 用户仅可读取其创建的对象。
func User(ctx context.Context, write bool) (Actor, error) {
	p, ok := principal.From(ctx)
	if !ok || p.Type != principal.TypeUser || p.HomeTenantID != "" ||
		p.PlatformAdmin || p.DataScope == principal.ScopeUnspecified {
		return Actor{}, ErrDenied
	}
	a := Actor{Tenant: p.TenantID, User: p.ID, All: p.DataScope == principal.ScopeAll}
	if a.Tenant == "" || a.User == "" || write && !a.All {
		return Actor{}, ErrDenied
	}
	return a, nil
}

// Change 表示一次需审计的目标操作，执行前按 request_id 和内容摘要去重。
type Change struct {
	Operation, TargetID, DeliveryID, RequestID, Reason string
	Expected, Revision, CredentialVersion              int64
	DisplayName                                        *string
	Config                                             *Destination
	Credential                                         *Credential
	DiffDigest                                         []byte
	RequestDigest                                      [32]byte
}

// Mutation 返回可安全重放的资源，不含凭据和业务载荷。
type Mutation struct {
	Target   *Target
	Test     *Probe
	Delivery *Delivery
}

// Facts 由租户事务在锁定目标后核对。
type Facts struct {
	Route                    Route
	Bindings, Pending, Tests int64
	CredentialState          string
	PassedAt                 time.Time
}

// Diff 是预览发布的比较依据。
type Diff struct {
	Active, Draft, Bindings, Pending int64
	Fields                           []string
	Digest                           [32]byte
}

// Page 是流水的半开查询窗口和键集位置。
type Page struct {
	From, Until, Before time.Time
	BeforeID, State     string
	Limit               int32
}

// Stats 只包含该目标的待办预算和脱敏状态计数。
type Stats struct {
	Count, Bytes      int64
	Oldest, ProbeTime time.Time
	Circuit           string
	Outcomes          map[string]int64
}

// Management 在同租户事务内执行 Change.Apply，提交配置、授权依据、审计与去重记录。
type Management interface {
	Change(context.Context, Actor, Change) (Mutation, error)
	Get(context.Context, Actor, string) (*Target, error)
	List(context.Context, Actor, listing.Query) ([]Target, int32, error)
	Preview(context.Context, Actor, string, int64) (Diff, error)
	Stats(context.Context, Actor, string) (Stats, error)
	GetTest(context.Context, Actor, string, string) (*Probe, error)
	ListTests(context.Context, Actor, string, Page) ([]Probe, error)
	GetDelivery(context.Context, Actor, string, string) (*Delivery, error)
	ListDeliveries(context.Context, Actor, string, Page) ([]Delivery, error)
}

// Prepare 在服务层解析完掩码与资源名后校验请求键、字段范围、编辑约束与静态策略。
func (c *Change) Prepare(route Route) error {
	if c.RequestID != "" || c.Operation == Reconcile {
		id, err := uuid.Parse(c.RequestID)
		if err != nil || id[6]>>4 != 4 || id[8]>>6 != 2 {
			return errorx.InvalidField("request_id", "需提供 UUIDv4")
		}
	}
	if c.Operation != Create && c.Expected <= 0 {
		return ErrConflict
	}
	if err := c.validateName(); err != nil {
		return err
	}
	if c.Config != nil {
		c.Config.Normalize()
		if _, err := route.Match(c.Config, true); err != nil {
			return err
		}
	}
	if c.Operation == Create {
		if c.Config == nil || c.DisplayName == nil {
			return ErrEndpoint
		}
		c.TargetID = idgen.NewString()
	}
	return nil
}

// Preview 以同一份快照计算展示字段及需重新核对的摘要，绑定目标、编辑号和在途影响。
func (t *Target) Preview(revision int64, f Facts) (Diff, error) {
	if t.Candidate == nil || revision != t.DraftRevision {
		return Diff{}, ErrConflict
	}
	x := Diff{Active: t.ActiveRevision, Draft: t.DraftRevision, Pending: f.Pending, Bindings: f.Bindings}
	x.Fields = changedFields(t.Published, t.Candidate)
	body, err := Encode(struct {
		Target        *Target
		Policy, Route int64
		Diff          Diff
	}{t, f.Route.PolicyRevision, f.Route.Revision, x})
	if err != nil {
		return Diff{}, ErrCorrupt.WithCause(err)
	}
	x.Digest = sha256.Sum256(body)
	return x, nil
}

func changedFields(a, b *Destination) []string {
	if a == nil {
		return []string{"destination"}
	}
	var out []string
	if a.Protocol != b.Protocol {
		out = append(out, "protocol")
	}
	if a.Host != b.Host || a.Port != b.Port || a.TLSProfile != b.TLSProfile ||
		!reflect.DeepEqual(a.Brokers, b.Brokers) {
		out = append(out, "endpoint")
	}
	if a.Resource() != b.Resource() {
		out = append(out, "resource")
	}
	if a.SchemaRevision != b.SchemaRevision || !reflect.DeepEqual(a.Projection, b.Projection) {
		out = append(out, "projection")
	}
	if len(out) == 0 && !reflect.DeepEqual(a, b) {
		out = append(out, "delivery")
	}
	return out
}

// Apply 只在租户事务持有目标锁时调用。变更失败时不返回部分结果。
func (c *Change) Apply(before Target, f Facts, now time.Time) (Target, error) {
	if c.Operation == Create {
		return Target{
			ID: c.TargetID, DisplayName: *c.DisplayName, State: Draft, Revision: 1, DraftRevision: 1,
			SendEpoch: 1, Created: now, Updated: now, Circuit: Closed, Candidate: c.Config,
		}, nil
	}
	if before.Revision != c.Expected {
		return Target{}, ErrConflict
	}
	t := before
	if err := c.apply(&t, f, now); err != nil {
		return Target{}, err
	}
	if c.Operation != Test && !reflect.DeepEqual(before, t) || c.Operation == Reset || c.Operation == Revoke {
		t.Revision++
		t.Updated = now
	}
	return t, nil
}

func (c *Change) apply(t *Target, f Facts, now time.Time) error {
	switch c.Operation {
	case Edit:
		c.edit(t)
	case Delete:
		if t.State == Active || f.Bindings+f.Pending+f.Tests != 0 {
			return ErrState
		}
		t.State = Deleted
	case Enable:
		return t.enable(f.Route)
	case Disable:
		if t.State == Active {
			t.State = Disabled
			t.SendEpoch++
		}
	case Reset:
		if t.Circuit != Open || t.State != Active {
			return ErrState
		}
	case Publish:
		return c.publish(t, f, now)
	default:
		return c.credential(t, f, now)
	}
	return nil
}

func (t *Target) enable(route Route) error {
	if t.State == Draft || !t.Approved(route) || t.Published == nil || t.Circuit == Blocked {
		return ErrState
	}
	if _, err := route.Match(t.Published, false); err != nil {
		return err
	}
	t.State = Active
	return nil
}

func (c *Change) publish(t *Target, f Facts, now time.Time) error {
	x, err := t.Preview(c.Revision, f)
	if err != nil || !bytes.Equal(x.Digest[:], c.DiffDigest) {
		return ErrConflict
	}
	if t.State == Active || f.Pending+f.Tests != 0 {
		return ErrState
	}
	if _, err := f.Route.Match(t.Candidate, false); err != nil {
		return err
	}
	if !f.passed(now) {
		return ErrTest
	}
	t.Published, t.ActiveRevision = t.Candidate, t.DraftRevision
	t.Candidate, t.DraftRevision = nil, 0
	t.State, t.Circuit = Disabled, Closed
	t.ActiveCredential, t.ApprovedRoute, t.ApprovedPolicy = 0, 0, 0
	t.SendEpoch++
	return nil
}

func (f Facts) passed(now time.Time) bool {
	return !f.PassedAt.IsZero() && !f.PassedAt.After(now) && now.Sub(f.PassedAt) <= 10*time.Minute
}

func (c *Change) credential(t *Target, f Facts, now time.Time) error {
	d := t.Config(c.Revision)
	if d == nil && c.Operation != Revoke {
		return ErrState
	}
	switch c.Operation {
	case Stage:
		if c.Credential == nil || !c.Credential.ValidFor(d.Protocol) {
			return ErrEndpoint
		}
		t.LatestCredential++
	case Revoke:
		if f.CredentialState == "" {
			return ErrNotFound
		}
		if t.ActiveCredential == c.CredentialVersion {
			t.ActiveCredential, t.ApprovedRoute, t.ApprovedPolicy = 0, 0, 0
			t.State = Disabled
			t.SendEpoch++
		}
	case Activate, Test:
		return c.approveCredential(t, d, f, now)
	default:
		return ErrState
	}
	return nil
}

func (c *Change) approveCredential(t *Target, d *Destination, f Facts, now time.Time) error {
	if _, err := f.Route.Match(d, false); err != nil {
		return err
	}
	if f.CredentialState != "STAGED" && f.CredentialState != Active {
		return ErrState
	}
	if c.Operation == Test {
		if f.Tests != 0 {
			return ErrQuota
		}
		return nil
	}
	if c.Revision != t.ActiveRevision || f.CredentialState != "STAGED" {
		return ErrState
	}
	if !f.passed(now) {
		return ErrTest
	}
	t.ActiveCredential, t.Rotated = c.CredentialVersion, now
	t.ApprovedRoute, t.ApprovedPolicy = f.Route.Revision, f.Route.PolicyRevision
	if t.Circuit == Blocked {
		t.Circuit = Closed
	}
	return nil
}

func (c *Change) validateName() error {
	if c.DisplayName != nil {
		name := *c.DisplayName
		if strings.TrimSpace(name) == "" || utf8.RuneCountInString(name) > 64 {
			return errorx.InvalidField("display_name", "名称须为 1 到 64 个字符")
		}
	}
	return nil
}

func (c *Change) edit(t *Target) {
	if c.DisplayName != nil {
		t.DisplayName = *c.DisplayName
	}
	if c.Config != nil && !reflect.DeepEqual(c.Config, t.Visible()) {
		t.Candidate, t.DraftRevision = c.Config, t.Revision+1
	}
}

// Approved 要求当前使用的密钥在同一条租户路由、同一代出站策略下试连并激活。
func (t *Target) Approved(r Route) bool {
	return t.ActiveCredential > 0 && t.ApprovedPolicy == r.PolicyRevision && t.ApprovedRoute == r.Revision
}
