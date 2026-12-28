package biz

import (
	"bytes"
	"context"
	"crypto/hmac"
	"encoding/json/v2"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// Page 表示已绑定租户、本人、过滤和授权版本的查询范围，流水翻页仅按时间与主键继续。
type Page struct {
	Filter             string
	Limit, Offset      int
	Start, End, Before time.Time
	LastID             uuid.UUID
}

// Catalog 是本服务主库上的配置读写端口。
type Catalog interface {
	Resource(ctx context.Context, tenant uuid.UUID, k Kind, ref Reference) (*Resource, error)
	Resources(ctx context.Context, tenant uuid.UUID, k Kind, p Page) ([]*Resource, int32, error)
	Save(ctx context.Context, tenant uuid.UUID, old, next *Resource, all bool) error
	Current(ctx context.Context, tenant uuid.UUID, dependencies []*Resource) error
	PendingAnnouncement(ctx context.Context, tenant, revision uuid.UUID) (*Resource, error)
	SettleAnnouncement(ctx context.Context, tenant uuid.UUID, r *Resource, at time.Time, result Activation) error
	ProbePassed(ctx context.Context, tenant uuid.UUID, r *Resource, after time.Time, policy int64) (bool, error)
	VerificationChannel(ctx context.Context, tenant uuid.UUID, field string) (*Resource, error)
}

// Edit 仅由管理入口构造。Content 和 Mask 分别是已解码请求与规范化可写字段。
type Edit struct {
	Call
	Kind Kind
	Reference
	Verb         string
	Expected     int64
	Mask         []string
	Content      Definition
	Digest       []byte
	Verification Reference
	Reason       string
}

// Snapshot 是发布或使用时取得的同一组受权路由依赖。持久化版本，不持久化运行时对象。
type Snapshot struct {
	guard        []byte
	Route        *Resource
	Bindings     []Branch
	Dependencies []*Resource
}

// Branch 保存已解析的渠道、模板与可选外部联系人修订。
type Branch struct {
	Channel, Template *Resource
	Selectors         []Selector
	Contacts          map[uuid.UUID]*Resource
}

// Get 读取管理视图，服务层按资源去除只写字段。
func (s *System) Get(ctx context.Context, a Actor, k Kind, ref Reference) (*Resource, error) {
	if !a.All {
		return nil, ErrDenied
	}
	r, err := s.repo.Resource(ctx, a.TenantID, k, ref)
	if err != nil {
		return nil, err
	}
	if r.State == Retired || ref.Version > 0 && r.State != Published && r.State != Disabled {
		return nil, ErrNotFound
	}
	return r, nil
}

// List 返回管理列表，不提供本人视图或内部获准目标。
func (s *System) List(ctx context.Context, a Actor, k Kind, p Page) ([]*Resource, int32, error) {
	if !a.All {
		return nil, 0, ErrDenied
	}
	return s.repo.Resources(ctx, a.TenantID, k, p)
}

// Edit 在短事务外准备变更，需要时回源核权，事务内以 etag 和审批依赖复核。
func (s *System) Edit(ctx context.Context, e *Edit) (*Resource, error) {
	if !e.All {
		return nil, ErrDenied
	}
	result, err := s.mutate(ctx, &e.Call, func(ctx context.Context) (commit, error) {
		old, next, err := s.nextRevision(ctx, e)
		if err != nil {
			return nil, err
		}
		if next == nil {
			return nil, ErrNotFound
		}
		validateBefore := s.now().Add(5 * time.Second)
		var deps []*Resource
		if old == nil || old.State != Retired {
			deps, err = s.prepareChange(ctx, e, next)
			if err != nil {
				return nil, err
			}
		}
		return func(ctx context.Context) (*Change, error) {
			if !s.now().Before(validateBefore) {
				return nil, ErrUnavailable
			}
			if err := s.repo.Current(ctx, e.TenantID, deps); err != nil {
				return nil, err
			}
			return s.saveChange(ctx, e, old, next)
		}, nil
	})
	if err != nil {
		return nil, err
	}
	return result.Resource, nil
}

func (s *System) saveChange(ctx context.Context, e *Edit, old, next *Resource) (*Change, error) {
	change := &Change{
		Entity: string(e.Kind), Action: e.Verb, Name: next.ID.String(), After: string(next.State),
		Resource: next,
	}
	if old != nil {
		change.Before = string(old.State)
		if old.State == Retired || e.Verb == "withdraw" && old.State == Disabled {
			change.Noop = true
			return change, nil
		}
	}
	if err := s.repo.Save(ctx, e.TenantID, old, next, e.Verb == "disable" && e.Version == 0); err != nil {
		return nil, err
	}
	if e.Kind == Contact && old != nil {
		if err := s.revokeContact(ctx, e.TenantID, old, next); err != nil {
			return nil, err
		}
	}
	return change, nil
}

func (s *System) nextRevision(ctx context.Context, e *Edit) (*Resource, *Resource, error) {
	now := s.now()
	if e.Verb == "create" {
		r := &Resource{
			Reference: Reference{ID: s.ids.New(), Version: 1}, RevisionID: s.ids.New(), Kind: e.Kind,
			Sequence: 1, State: Draft, CreatedAt: now, UpdatedAt: now, Definition: e.Content,
			Editor: e.UserID,
		}
		if e.Kind == Channel {
			r.Approval.CredentialRevision = 1
		}
		return nil, r, nil
	}
	old, err := s.repo.Resource(ctx, e.TenantID, e.Kind, e.Reference)
	if err != nil {
		return nil, nil, err
	}
	if old.State == Retired {
		if e.Verb != "delete" {
			return nil, nil, ErrNotFound
		}
		return old, old, nil
	}
	if old.State == Disabled && e.Verb == "withdraw" {
		return old, old, nil
	}
	if e.Expected > 0 && e.Expected != old.Sequence {
		return nil, nil, ErrConflict
	}
	next := *old
	next.UpdatedAt = now
	next.Sequence++
	if e.Verb == "update" || e.Verb == "rotateSecret" {
		if e.Kind == Announcement && old.Approver != uuid.Nil {
			return nil, nil, ErrDisabled
		}
		next, err = s.newDraft(e, &next)
		if err != nil {
			return nil, nil, err
		}
	}
	return old, &next, nil
}

func (s *System) newDraft(e *Edit, r *Resource) (Resource, error) {
	payload := r.Definition
	if e.Verb == "rotateSecret" {
		if r.Kind != Channel || !payload.Endpoint.SameIdentity(payload.ChannelType, e.Content.Endpoint) {
			return Resource{}, errorx.InvalidField("endpoint", "轮换不能改变提供商主体和目的")
		}
		payload.Endpoint = e.Content.Endpoint
	} else if err := payload.patch(e); err != nil {
		return Resource{}, err
	}
	next := Resource{
		Reference: Reference{ID: r.ID, Version: r.Sequence}, Kind: r.Kind, Sequence: r.Sequence,
		CreatedAt: r.CreatedAt, UpdatedAt: r.UpdatedAt, RevisionID: s.ids.New(), State: Draft,
		Editor: e.UserID, Definition: payload,
	}
	if r.Kind == Channel {
		next.Approval.CredentialRevision = r.Approval.CredentialRevision
		if e.Verb == "rotateSecret" || slices.Contains(e.Mask, "endpoint") {
			next.Approval.CredentialRevision++
			next.Approval.Rotate = r.Definition.Endpoint.SameIdentity(payload.ChannelType, payload.Endpoint)
		}
	}
	return next, nil
}

func (s *System) prepareChange(ctx context.Context, e *Edit, r *Resource) ([]*Resource, error) {
	switch e.Verb {
	case "create", "update", "rotateSecret":
		if err := r.validate(s.now()); err != nil {
			return nil, err
		}
		return nil, s.digest(e.TenantID, r)
	case "delete":
		if r.State != Draft && r.State != Disabled {
			return nil, ErrDisabled
		}
		r.State = Retired
	case "reject":
		if r.State != Review || !hmac.Equal(e.Digest, r.Digest) {
			return nil, ErrApproval
		}
		r.State = Draft
		r.Submitter = uuid.Nil
		r.Grants = nil
	case "withdraw", "disable":
		if !stoppable(e, r) {
			return nil, ErrDisabled
		}
		r.State = Disabled
	case "submit", "publish":
		if !s.gate.Internal(e.TenantID) {
			return nil, ErrDenied
		}
		return s.approval(ctx, e, r)
	default:
		return nil, errorx.InvalidField("action", "不支持的管理动作")
	}
	return nil, nil
}

func (s *System) digest(tenant uuid.UUID, r *Resource) error {
	if r.Kind == Channel && r.Definition.ChannelType != Inbox {
		identity := r.Definition.Endpoint.Identity(r.Definition.ChannelType)
		r.Approval.AccountHash = s.sign(tenant, "channel/account", []byte(identity))
	}
	var err error
	r.Digest, err = s.fingerprint(tenant, "catalog/"+string(r.Kind), struct {
		ID           uuid.UUID
		Definition   Definition
		Verification Reference
	}{r.RevisionID, r.Definition, r.Approval.Verification})
	return err
}

func (s *System) approval(ctx context.Context, e *Edit, r *Resource) ([]*Resource, error) {
	if err := r.validate(s.now()); err != nil {
		return nil, err
	}
	if e.Verb == "submit" {
		if r.State != Draft {
			return nil, ErrApproval
		}
		r.Approval.Verification = e.Verification
		if err := s.digest(e.TenantID, r); err != nil {
			return nil, err
		}
	} else if r.State != Review || r.Kind == Contact || !hmac.Equal(e.Digest, r.Digest) {
		return nil, ErrApproval
	}
	deps, err := s.dependencies(ctx, e.TenantID, r)
	if err != nil {
		return nil, err
	}
	if !s.admitted(e.TenantID, r) {
		return nil, ErrDenied
	}
	if e.Verb == "publish" && !r.mayApprove(e.UserID) {
		return nil, ErrApproval
	}
	grant := management(e.UserID, "notify:"+string(r.Kind)+":"+e.Verb)
	grants := append(slices.Clone(r.Grants), grant)
	r.Grants, err = s.auth.Check(ctx, e.TenantID, grants)
	if err != nil {
		return nil, err
	}
	if e.Verb == "submit" {
		r.Submitter = e.UserID
		r.State = Review
		if r.Kind == Announcement {
			r.Approval.Targets = nil
		}
		return deps, nil
	}
	return deps, s.publishRevision(ctx, e, r)
}

// 公告虽需双人批准，仅产生站内效果。混合路由按整体复核授权，避免漏掉外发分支。
func (s *System) admitted(t uuid.UUID, r *Resource) bool {
	if r.Kind == Announcement || !r.Approval.External {
		return s.gate.Internal(t)
	}
	return s.gate.External(t)
}

func (s *System) publishRevision(ctx context.Context, e *Edit, r *Resource) error {
	if r.Kind == Channel && r.Approval.External {
		ok, err := s.repo.ProbePassed(ctx, e.TenantID, r, s.now().Add(-24*time.Hour), s.policy)
		if err != nil {
			return err
		}
		if !ok {
			return ErrApproval
		}
	}
	if r.Kind == Channel && r.Approval.External && r.Approval.DeliveryCapable {
		if len(r.Grants) == 0 {
			return ErrDenied
		}
		grant := r.Grants[len(r.Grants)-1]
		if grant.UserID != e.UserID {
			return ErrDenied
		}
		r.Approval.Query = &grant
	}
	r.Approver = e.UserID
	r.ApprovedAt = s.now()
	if r.Kind == Announcement {
		if !r.Definition.EndAt.After(r.ApprovedAt) {
			return ErrDisabled
		}
		if r.StartTime().After(r.ApprovedAt) {
			// 审批只确认选择器可用，定向公告的实际名单在展示期开始后确定。
			r.Approval.Targets = nil
		}
	}
	r.State = Published
	return nil
}

func management(user uuid.UUID, permissions ...string) Grant {
	return Grant{UserID: user, Purpose: "PERMISSIONS", Permissions: permissions}
}

func (s *System) dependencies(ctx context.Context, tenant uuid.UUID, r *Resource) ([]*Resource, error) {
	switch r.Kind {
	case Route:
		snapshot, err := s.resolveRoute(ctx, tenant, r)
		if err != nil {
			return nil, err
		}
		return snapshot.Dependencies, nil
	case Contact:
		ch, err := s.repo.Resource(ctx, tenant, Channel, r.Approval.Verification)
		if err != nil {
			return nil, err
		}
		if !ch.Definition.Verification || ch.State != Published {
			return nil, ErrApproval
		}
		if _, err := dispatch.NormalizeAddress(ch.Definition.ChannelType, r.Definition.Address); err != nil {
			return nil, ErrUnverified
		}
		if _, err := s.auth.Check(ctx, tenant, ch.Grants); err != nil {
			return nil, err
		}
		return []*Resource{ch}, nil
	case Announcement:
		return nil, s.checkAudience(ctx, tenant, r)
	default:
	}
	return nil, nil
}

func (s *System) checkAudience(ctx context.Context, tenant uuid.UUID, r *Resource) error {
	r.Approval.Targets = nil
	if !r.Definition.AllUsers {
		people, err := s.auth.Recipients(ctx, tenant, r.Definition.Audience, "", nil)
		if err != nil {
			return err
		}
		if len(people) == 0 || len(people) > 500 {
			return ErrSelector
		}
		r.Approval.Targets = make([]uuid.UUID, 0, len(people))
		seen := make(map[uuid.UUID]bool, len(people))
		for _, person := range people {
			if person.UserID == uuid.Nil || seen[person.UserID] {
				return ErrSelector
			}
			seen[person.UserID] = true
			r.Approval.Targets = append(r.Approval.Targets, person.UserID)
		}
	}
	return nil
}

func (s *System) branch(ctx context.Context, tenant uuid.UUID, b Binding, d *Definition) (Branch, error) {
	ch, err := s.repo.Resource(ctx, tenant, Channel, b.Channel)
	if err != nil {
		return Branch{}, err
	}
	t, err := s.repo.Resource(ctx, tenant, Template, b.Template)
	if err != nil {
		return Branch{}, err
	}
	if ch.State != Published || t.State != Published {
		return Branch{}, ErrDisabled
	}
	if t.Definition.Category != d.Category {
		return Branch{}, templateError("category", "模板分类与路由不同")
	}
	kind := ch.Definition.ChannelType
	sample := Sample{Channel: kind, RouteLocale: d.DefaultLocale}
	if d.MergeWindow != 0 {
		sample.MemberCount = 2
	}
	_, _, err = t.Definition.selectVariant(sample)
	if err != nil {
		return Branch{}, err
	}

	br := Branch{Channel: ch, Template: t, Selectors: b.Selectors, Contacts: map[uuid.UUID]*Resource{}}
	for _, sel := range b.Selectors {
		if !allowedSelector(sel, kind, len(b.Selectors) == 1) {
			return Branch{}, ErrSelector
		}
		if sel.Kind != External {
			continue
		}
		ref := Reference{ID: sel.ID, Version: sel.Version}
		c, err := s.repo.Resource(ctx, tenant, Contact, ref)
		if err != nil {
			return Branch{}, err
		}
		if c.State != Published || !c.Definition.consents(d.Category, kind, s.now()) {
			return Branch{}, ErrUnverified
		}
		br.Contacts[c.ID] = c
	}
	return br, nil
}

func (s *System) resolveRoute(ctx context.Context, tenant uuid.UUID, r *Resource) (*Snapshot, error) {
	d := &r.Definition
	group := &Snapshot{Route: r, Bindings: make([]Branch, 0, len(d.Bindings))}
	r.Approval.DeliveryCapable = true
	for i, b := range d.Bindings {
		br, err := s.branch(ctx, tenant, b, d)
		if err != nil {
			return nil, err
		}
		if i == 0 {
			r.Approval.Variables = br.Template.Definition.Variables
		}
		if err := validateVariables(r.Approval.Variables, br.Template.Definition.Variables,
			d.Sources); err != nil {
			return nil, err
		}
		r.Approval.External = r.Approval.External || br.Channel.Approval.External
		r.Approval.DeliveryCapable = r.Approval.DeliveryCapable && br.Channel.Approval.DeliveryCapable
		group.Dependencies = append(group.Dependencies, br.Channel, br.Template)
		for _, contact := range br.Contacts {
			group.Dependencies = append(group.Dependencies, contact)
		}
		group.Bindings = append(group.Bindings, br)
	}
	if len(group.Bindings) == 0 {
		return nil, ErrSelector
	}
	all := slices.Clone(r.Grants)
	for _, dep := range group.Dependencies {
		all = append(all, dep.Grants...)
	}
	for batch := range slices.Chunk(distinctGrantChecks(all), 100) {
		if _, err := s.auth.Check(ctx, tenant, batch); err != nil {
			return nil, err
		}
	}
	return group, nil
}

func validateVariables(first, other []Variable, sources []string) error {
	for _, v := range first {
		for _, source := range sources {
			if len(v.Sources) > 0 && !slices.Contains(v.Sources, source) {
				return templateError(v.Key, "未授权来源")
			}
		}
	}
	a, err := json.Marshal(first, json.Deterministic(true))
	if err != nil {
		return err
	}
	b, err := json.Marshal(other, json.Deterministic(true))
	if err != nil {
		return err
	}
	if !bytes.Equal(a, b) {
		return templateError("variables", "各分支参数契约不同")
	}
	return nil
}

// RouteSnapshot 按精确修订核实公布状态和依赖，禁用时返回只带能力说明的不可用结果。
func (s *System) RouteSnapshot(ctx context.Context, tenant uuid.UUID, ref Reference, source string) (*Resource, error) {
	r, err := s.repo.Resource(ctx, tenant, Route, ref)
	if err != nil {
		return nil, err
	}
	if ref.Version < 1 || !slices.Contains(r.Definition.Sources, source) {
		return nil, ErrNotFound
	}
	if r.State != Published {
		return r, nil
	}
	if !s.admitted(tenant, r) {
		r.State = Disabled
		return r, nil
	}
	if _, err := s.resolveRoute(ctx, tenant, r); err != nil {
		if errors.Is(err, ErrDisabled) || errors.Is(err, ErrDenied) || errors.Is(err, ErrUnverified) {
			r.State = Disabled
			return r, nil
		}
		return nil, err
	}
	return r, nil
}

func (d *Definition) patch(e *Edit) error {
	c := e.Content
	operations := map[string]func(){
		"display_name":          func() { d.DisplayName = c.DisplayName },
		"endpoint":              func() { d.Endpoint = c.Endpoint },
		"rate_limit":            func() { d.RateLimit = c.RateLimit },
		"require_receipt":       func() { d.RequireReceipt = c.RequireReceipt },
		"verification":          func() { d.Verification = c.Verification },
		"verification_template": func() { d.VerificationTemplate = c.VerificationTemplate },
		"test_template":         func() { d.TestTemplate = c.TestTemplate },
		"address":               func() { d.Address = c.Address },
		"locale":                func() { d.Locale = c.Locale },
		"availability":          func() { d.Availability = c.Availability },
		"consent":               func() { d.Consent = c.Consent },
		"category":              func() { d.Category = c.Category },
		"variables":             func() { d.Variables = c.Variables },
		"localizations":         func() { d.Localizations = c.Localizations; d.Texts = c.Texts },
		"default_locale":        func() { d.DefaultLocale = c.DefaultLocale },
		"sources":               func() { d.Sources = c.Sources },
		"bindings":              func() { d.Bindings = c.Bindings },
		"merge_window":          func() { d.MergeWindow = c.MergeWindow },
		"max_age":               func() { d.MaxAge = c.MaxAge },
		"audience":              func() { d.Audience = c.Audience; d.AllUsers = c.AllUsers },
		"start_time":            func() { d.StartAt = c.StartAt },
		"end_time":              func() { d.EndAt = c.EndAt },
	}
	if len(e.Mask) == 0 {
		return errorx.InvalidField("update_mask", "没有可更新的字段")
	}
	for _, field := range e.Mask {
		op, ok := operations[field]
		if !ok {
			return errorx.InvalidField("update_mask", "字段不可更新")
		}
		op()
	}
	return nil
}

func stoppable(e *Edit, r *Resource) bool {
	return r.State == Published || r.State == Disabled || r.State == Verifying ||
		e.Version == 0 && e.Verb == "disable"
}

func (r *Resource) mayApprove(who uuid.UUID) bool {
	return !r.dualApproval() || r.Editor != who && r.Submitter != who
}
