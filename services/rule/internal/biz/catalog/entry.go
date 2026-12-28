package catalog

import (
	"context"
	"slices"
	"sync"
	"time"
	"uuid"

	"golang.org/x/time/rate"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type quotas struct {
	mu      sync.Mutex
	apps    map[string]*rate.Limiter
	tests   []time.Time
	running int
}

func (q *quotas) webhook(id string, now time.Time) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.apps == nil {
		q.apps = map[string]*rate.Limiter{}
	}
	if q.apps[id] == nil {
		q.apps[id] = rate.NewLimiter(20, 40)
	}
	return q.apps[id].AllowN(now, 1)
}

func (q *quotas) reserve(now time.Time) (func(), error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.tests = slices.DeleteFunc(q.tests, func(t time.Time) bool { return now.Sub(t) >= time.Minute })
	if q.running >= 2 || len(q.tests) >= 30 {
		return nil, limited()
	}
	q.running++
	q.tests = append(q.tests, now)
	return func() { q.mu.Lock(); q.running--; q.mu.Unlock() }, nil
}

func limited() error {
	return errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "当前租户或应用已达到规则请求上限")
}

// Run 统一手动和签名入口。技术性重复从原 MID 恢复，保持首次选中的版本和发起者上限。
func (c *Catalog) Run(ctx context.Context, t Trigger) (workflow.ExecutionView, error) {
	if !c.allowed(t.TenantID, false) {
		return workflow.ExecutionView{}, ErrDenied
	}
	source, grant, err := c.entryGrant(ctx, t)
	if err != nil {
		return workflow.ExecutionView{}, err
	}
	// 即使业务键已命中，也要先核对入口仍启用且当前 APP 仍在白名单内。
	b, at, err := c.activeEntry(ctx, t, source)
	if err != nil {
		return workflow.ExecutionView{}, err
	}
	fixed, execution, err := c.store.ResumeInput(ctx, t)
	if err != nil {
		return workflow.ExecutionView{}, err
	}
	if fixed.MID == "" {
		request, err := runRequest(t, b, grant, at)
		if err != nil {
			return workflow.ExecutionView{}, err
		}
		return c.acceptInput(ctx, t, request)
	}
	if execution == "" && !sameGrant(fixed.Grant, grant) {
		return workflow.ExecutionView{}, ErrDenied
	}
	if !t.All && t.Type == "USER" && fixed.DeviceID != "" && fixed.DeviceID != b.DeviceID {
		if err := c.allVisible(ctx, t.Actor, []string{fixed.DeviceID}); err != nil {
			return workflow.ExecutionView{}, err
		}
	}
	return c.runFixed(ctx, t, fixed, execution)
}

func (c *Catalog) acceptInput(ctx context.Context, t Trigger, r workflow.RunRequest) (workflow.ExecutionView, error) {
	fixed, execution, err := c.store.Accept(ctx, t, r)
	if err != nil {
		return workflow.ExecutionView{}, err
	}
	return c.runFixed(ctx, t, fixed, execution)
}

func (c *Catalog) runFixed(
	ctx context.Context,
	t Trigger,
	fixed workflow.RunRequest,
	execution string,
) (workflow.ExecutionView, error) {
	if fixed.ActorID != t.ID || fixed.AccessKeyRef != t.AccessKey || fixed.AppRevision != t.AppRevision {
		return workflow.ExecutionView{}, ErrDenied
	}
	if execution != "" {
		return c.runtime.GetExecution(ctx, workflow.Query{TenantID: t.TenantID, ExecutionID: execution, All: true})
	}
	return c.runtime.Run(ctx, fixed)
}

// CompleteInput 由执行事务调用。若关联失败，执行和后续动作必须一并回滚。
func (c *Catalog) CompleteInput(ctx context.Context, r workflow.RunRequest, execution string) error {
	return c.store.Completed(ctx, r, execution)
}

func (c *Catalog) entryGrant(ctx context.Context, t Trigger) (ruleengine.Source, workflow.Grant, error) {
	var r workflow.Grant
	now := c.now()
	source := ruleengine.Manual
	permission := "rule:rule:run"
	if t.SourceEventID != "" {
		if t.Type != "APP" || t.AccessKey == "" || t.AppRevision <= 0 {
			return "", r, ErrDenied
		}
		if !c.slot(t.TenantID).limits.webhook(t.ID, now) {
			return "", r, limited()
		}
		source = ruleengine.Webhook
		permission = "rule:rule:triggerWebhook"
	} else {
		if t.Type != "USER" {
			return "", r, ErrDenied
		}
		if _, err := c.GetRule(ctx, t.Actor, t.RuleID); err != nil {
			return "", r, err
		}
	}
	grant, err := c.grant(ctx, t.TenantID, Check{
		Grant:     workflow.Grant{AuthorizerID: t.ID, PrincipalType: t.Type, Permissions: []string{permission}},
		AccessKey: t.AccessKey, AppRevision: t.AppRevision,
	})
	if err != nil {
		return "", r, err
	}
	return source, grant, nil
}

func (c *Catalog) activeEntry(ctx context.Context, t Trigger,
	source ruleengine.Source,
) (workflow.Binding, time.Time, error) {
	var zero workflow.Binding
	now := c.now()
	v, err := c.load(ctx, t.TenantID, false, true)
	if err != nil {
		return zero, now, err
	}
	selected, err := v.named(t, source, now)
	if err != nil {
		return zero, now, err
	}
	needs := !selected.item.Binding.Selector.bound() || len(selected.release.Version.Spec.DeviceProducts) > 0
	if needs && !v.fresh(c, true) {
		v, err = c.load(ctx, t.TenantID, true, true)
		if err != nil {
			return zero, now, err
		}
		now = c.now()
		selected, err = v.named(t, source, now)
		if err != nil {
			return zero, now, err
		}
	}
	if source == ruleengine.Manual {
		if err := c.visible(ctx, t.Actor, selected.item.Binding.Selector); err != nil {
			return zero, now, err
		}
		if err := c.dependenciesVisible(ctx, t.Actor, selected.release.Version.Spec.Draft.Definition); err != nil {
			return zero, now, err
		}
	}
	b, err := v.entryBinding(selected, now)
	if err != nil {
		return zero, now, err
	}
	return b, now, c.permit(ctx, t.TenantID, []workflow.Binding{b})
}

func runRequest(t Trigger, b workflow.Binding, grant workflow.Grant, now time.Time) (workflow.RunRequest, error) {
	if err := validateInput(t.Body, b.Definition); err != nil {
		return workflow.RunRequest{}, err
	}
	key := t.RequestID
	if key == "" {
		key = uuid.NewV4().String()
	}
	return workflow.RunRequest{
		TenantID:        t.TenantID,
		RuleID:          t.RuleID,
		BindingID:       b.BindingID,
		VersionID:       b.VersionID,
		BindingRevision: b.BindingRevision,
		MID:             idgen.NewString(),
		RequestID:       key,
		ActorID:         t.ID,
		SourceEventID:   t.SourceEventID,
		AccessKeyRef:    t.AccessKey,
		AppRevision:     t.AppRevision,
		DeviceID:        b.DeviceID,
		ProductID:       b.ProductID,
		AcceptedAt:      now,
		Grant:           grant,
		InputJSON:       t.Body,
	}, nil
}

func (v *view) named(t Trigger, source ruleengine.Source, at time.Time) (*entry, error) {
	var selected *entry
	for _, e := range v.entries {
		if !matchesEntry(e, t, source, at) {
			continue
		}
		if selected != nil {
			return nil, ErrConflict
		}
		selected = &e
	}
	if selected == nil {
		return nil, ErrMissing
	}
	return selected, nil
}

func (v *view) entryBinding(selected *entry, at time.Time) (workflow.Binding, error) {
	var objectID string
	s := selected.item.Binding.Selector
	if !s.bound() {
		if len(s.Devices) != 1 {
			return workflow.Binding{}, ErrIncomplete
		}
		objectID = s.Devices[0]
	}
	b, ok, err := v.bind(*selected, workflow.Selection{At: at, DeviceID: objectID})
	if err != nil {
		return workflow.Binding{}, err
	}
	if !ok {
		return workflow.Binding{}, ErrIncomplete
	}
	return b, nil
}

func matchesEntry(e entry, t Trigger, source ruleengine.Source, at time.Time) bool {
	b := e.item.Binding
	if e.release.Version.RuleID != t.RuleID || t.BindingID != "" && t.BindingID != b.ID {
		return false
	}
	if e.release.Version.Spec.Draft.Definition.Trigger.Kind != source {
		return false
	}
	if e.item.From.After(at) || !e.item.Until.IsZero() && !at.Before(e.item.Until) {
		return false
	}
	if source == ruleengine.Webhook && !slices.Contains(b.Selector.Apps, t.ID) {
		return false
	}
	return true
}

func validateInput(body []byte, d ruleengine.Definition) error {
	if len(body) < 1 || len(body) > 65536 {
		return errorx.InvalidField("input_json", "输入须为非空对象且不得超过 64 KiB")
	}
	data, err := workflow.ParseObject(body)
	if err != nil {
		return errorx.InvalidField("input_json", "输入不是合法的标量对象")
	}
	for rIndex := range d.Reads {
		r := &d.Reads[rIndex]
		if r.Kind != ruleengine.Point {
			continue
		}
		switch r.Path {
		case "tenant_id", "product_id", "device_id", "target", "source", "role", "event_time", "receive_time",
			"mid", "root_mid", "causation_mid", "hop", "app_id", "access_key", "subject", "scope",
			"actor", "principal", "credentials", "target_id", "authorizer_id", "grant_ref", "access_key_ref":
			return errorx.InvalidField("input_json", "受理输入不能覆盖身份、目标或时钟")
		}
		field, ok := data[r.Path]
		if !ok || field.Invalid || field.Value.Type != r.Type {
			return errorx.InvalidField("input_json", "输入缺少声明字段或类型不匹配")
		}
		delete(data, r.Path)
	}
	if len(data) != 0 {
		return errorx.InvalidField("input_json", "输入含有未声明字段")
	}
	return nil
}
