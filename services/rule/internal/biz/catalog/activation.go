package catalog

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// Prepared 是同一任务步骤在写事务之前得到的完整只读结论。
type Prepared struct {
	related     []Release
	release     Release
	snapshot    *view
	seeds       []Seed
	lease       Lease
	permitUntil time.Time
}

// Checkpoint 将页游标限定在同一候选、目录代与范围快照。集合变化时从头幂等登记。
// 对象按绑定和设备的稳定顺序排列，游标与该页所有暂存行在同一事务持久化。
type Checkpoint struct {
	Release              string
	Cursor, Total        int
	Generation, ScopeSeq int64
}

func (p Prepared) position(prev Checkpoint) Checkpoint {
	current := Checkpoint{
		Release:    p.release.ID,
		Total:      len(p.seeds),
		Generation: p.snapshot.Generation,
		ScopeSeq:   p.snapshot.ScopeSeq,
	}
	oldCursor := prev.Cursor
	prev.Cursor = 0
	if current == prev {
		current.Cursor = oldCursor
	}
	return current
}

// Step 是本次推进的检查点，零重试时间且未完成表示立即投递下一步。
type Step struct {
	Checkpoint
	RetryAt time.Time
	Done    bool
	Task    Task
}

const preparationLimit = 5 * time.Minute

// DeferPublication 让缺少运行能力的副本交还原检查点，沿用发布的准备期限。
func (c *Catalog) DeferPublication(created time.Time) (time.Time, error) {
	now := c.now()
	deadline := created.Add(preparationLimit)
	if !now.Before(deadline) {
		return time.Time{}, invalid("候选未能在五分钟内完成准备")
	}
	return capDispatch(now.Add(time.Second), deadline), nil
}

// Prepare 在事务外重取授权、依赖和成员范围，重编译已冻结的版本并确认本副本加载完成。
func (c *Catalog) Prepare(ctx context.Context, tenant, release string) (Prepared, error) {
	v, err := c.load(ctx, tenant, false, true)
	if err != nil {
		return Prepared{}, err
	}
	for rIndex := range v.Releases {
		r := &v.Releases[rIndex]
		if r.ID != release || r.State != "PREPARING" {
			continue
		}
		if r.Operation != "DISABLE" && !c.allowed(tenant, false) {
			return Prepared{}, ErrDenied
		}
		if c.now().Sub(r.CreatedAt) >= preparationLimit {
			return Prepared{}, invalid("候选未能在五分钟内完成准备")
		}
		return c.prepareBatch(ctx, v, r)
	}
	return Prepared{}, ErrConflict
}

func (c *Catalog) verifySpec(ctx context.Context, v *view, r Release) error {
	if r.Operation == "DISABLE" {
		return nil
	}
	var bindings []Binding
	for itemIndex := range r.Items {
		item := &r.Items[itemIndex]
		bindings = append(bindings, item.Binding)
	}
	rule := Rule{Stamp: Stamp{TenantID: r.TenantID, ID: r.Version.RuleID}, Draft: r.Version.Spec.Draft}
	if needsScope(rule, bindings) && !v.fresh(c, true) {
		return ErrIncomplete
	}
	spec, err := c.resolve(ctx, v, rule, bindings)
	if err != nil {
		return err
	}
	got, err := digest(spec)
	if err != nil {
		return err
	}
	if got != r.Version.Digest {
		return invalid("候选依赖的修订、范围或目标发生变化")
	}
	plan := v.plans[r.ID]
	if err := checkBudget(
		v,
		candidate{rule: rule, bindings: bindings, spec: spec, Preview: Preview{Cost: plan.main.Cost()}},
	); err != nil {
		return err
	}
	for _, node := range slices.Sorted(maps.Keys(spec.Draft.Scripts)) {
		hash := spec.Draft.Scripts[node]
		source, err := c.store.Script(ctx, r.TenantID, rule.ID, node, hash)
		if err != nil {
			return err
		}
		if err := c.access.ValidateScript(
			ctx,
			r.TenantID,
			rule.ID,
			Script{NodeID: node, Digest: hash, Source: source},
		); err != nil {
			return err
		}
	}
	return nil
}

func seeds(v *view, r Release) []Seed {
	if !hasMissing(r.Version.Spec.Draft.Definition) {
		return nil
	}
	var out []Seed
	for iIndex := range r.Items {
		i := &r.Items[iIndex]
		if !i.Enabled {
			continue
		}
		ds := v.scope.objects(i.Binding.Selector, v.LastCutover)
		for dIndex := range ds {
			d := &ds[dIndex]
			if !i.objectBand(d.Key.ID, d.Data.ProductID).Since.IsZero() {
				continue
			}
			out = append(
				out,
				Seed{
					ID:        idgen.NewString(),
					ReleaseID: r.ID,
					BindingID: i.Binding.ID,
					ObjectID:  d.Key.ID,
					SegmentID: d.ID,
				},
			)
		}
	}
	return out
}

// Apply 在已经锁定任务行的事务中，每一步准备至多 500 个对象或提交整个切换。
func (c *Catalog) Apply(ctx context.Context, p Prepared, prev Checkpoint) (Step, error) {
	r, v := p.release, p.snapshot
	if r.Operation != "DISABLE" && !c.allowed(r.TenantID, false) {
		return Step{}, ErrDenied
	}
	m, err := c.store.Mark(ctx, r.TenantID, true)
	if err != nil {
		return Step{}, err
	}
	if m.Generation != v.Generation || m.ScopeSeq != v.ScopeSeq || !p.lease.Valid() ||
		!p.permitUntil.IsZero() && !c.now().Before(p.permitUntil) {
		return Step{RetryAt: c.now().Add(100 * time.Millisecond)}, nil
	}
	pos := p.position(prev)
	cursor := pos.Cursor
	if cursor < 0 || cursor > len(p.seeds) {
		return Step{}, ErrConflict
	}
	if cursor < len(p.seeds) {
		end := min(cursor+500, len(p.seeds))
		if err := p.stage(ctx, c, p.seeds[cursor:end]); err != nil {
			return Step{}, err
		}
		pos.Cursor = end
		return Step{Checkpoint: pos}, nil
	}
	return c.commitReady(ctx, p, m, pos)
}

func (c *Catalog) commitReady(ctx context.Context, p Prepared, m Mark, pos Checkpoint) (Step, error) {
	r, v := p.release, p.snapshot
	ready, err := c.store.Ready(ctx, r, v.readyDigest)
	if err == nil && ready {
		ready, err = c.alarmReady(ctx, p)
	}
	if err != nil {
		return Step{}, err
	}
	if !ready {
		return Step{Checkpoint: pos, RetryAt: c.now().Add(time.Second)}, nil
	}
	if c.now().Sub(r.CreatedAt) >= preparationLimit {
		return Step{}, invalid("发布等待已过期")
	}
	at := boundary(m, c.now())
	if err := c.install(ctx, v, &r, m.Generation+1, at); err != nil {
		return Step{}, err
	}
	related := slices.Clone(p.related)
	for i := range related {
		if err := c.install(ctx, v, &related[i], r.Generation, at); err != nil {
			return Step{}, err
		}
	}
	if err := c.store.Activate(ctx, r, related); err != nil {
		return Step{}, err
	}
	return Step{Done: true, Task: Task{
		ID: r.TaskID, ReleaseID: r.ID, VersionID: r.Version.ID,
		EffectiveAt: r.EffectiveAt, Generation: r.Generation,
	}}, nil
}

// alarmReady 要求告警变化触发的版本在激活前已有起始界限，否则首次启用会从未知历史开始追赶。
func (c *Catalog) alarmReady(ctx context.Context, p Prepared) (bool, error) {
	releases := append([]Release{p.release}, p.related...)
	for i := range releases {
		r := &releases[i]
		if r.Operation != "DISABLE" && r.Version.Spec.Draft.Definition.Trigger.Kind == ruleengine.Alarm {
			return c.runtime.AlarmStarted(ctx, r.TenantID)
		}
	}
	return true, nil
}

// schedule 在切换的同一事务确定 cron 或聚合输入集合。首报缺失由已经暂存的对象逐批接管。
func (c *Catalog) schedule(ctx context.Context, v *view, r Release, item *Item) error {
	spec := r.Version.Spec
	kind := spec.Draft.Definition.Trigger.Kind
	periodic := item.Enabled && scheduled(kind)
	for _, e := range v.entries {
		if e.item.Binding.ID != item.Binding.ID || !e.item.Until.IsZero() {
			continue
		}
		if periodic && scheduled(e.release.Version.Spec.Draft.Definition.Trigger.Kind) {
			continue
		}
		if err := c.unschedule(ctx, e, *item, r.EffectiveAt, spec.Draft.Definition.FormatVersion); err != nil {
			return err
		}
	}
	if !periodic {
		return nil
	}
	b := item.Binding
	fixed := workflow.Binding{
		TenantID: r.TenantID, RuleID: r.Version.RuleID, BindingID: b.ID, BindingRevision: b.Revision,
		VersionID: r.Version.ID, ReleaseID: r.ID, ProductID: b.Selector.ProductID,
		ScopeRevision: v.ScopeSeq, CatalogGeneration: r.Generation, ValidFrom: r.EffectiveAt,
		StateEpoch: item.band("").ID, Grant: r.Grant, Plan: v.plans[r.ID].main, Definition: spec.Draft.Definition,
		PolicyID: spec.Draft.Managed.PolicyID, PolicyRevision: spec.Draft.Managed.Revision,
	}
	ds := v.scope.objects(b.Selector, r.EffectiveAt)
	for dIndex := range ds {
		d := &ds[dIndex]
		model := spec.Models[d.Data.ProductID]
		fixed.ProductID, fixed.ModelVersion = d.Data.ProductID, model.Version
		fixed.Members = append(fixed.Members, member("SOURCE", b, *d, model))
	}
	return c.runtime.Schedule(ctx, fixed, r.EffectiveAt, true)
}

func scheduled(kind ruleengine.Source) bool {
	return kind == ruleengine.Cron || kind == ruleengine.Aggregate
}

func (c *Catalog) unschedule(ctx context.Context, e entry, next Item, at time.Time, nextFormat int) error {
	def := e.release.Version.Spec.Draft.Definition
	b := e.item.Binding
	prev := workflow.Binding{
		TenantID: b.TenantID, RuleID: b.RuleID, BindingID: b.ID, BindingRevision: b.Revision,
		ReleaseID: e.release.ID, VersionID: e.release.Version.ID, Definition: def, Plan: e.plan.main,
		Grant: e.release.Grant, StateEpoch: e.item.band("").ID,
	}
	if scheduled(def.Trigger.Kind) {
		return c.runtime.Schedule(ctx, prev, at, false)
	}
	if def.FormatVersion == 2 || nextFormat == 2 {
		if next.Enabled && maps.Equal(e.item.Bands, next.Bands) {
			return nil
		}
		// 同一绑定下各产品和单独覆盖的设备可处于不同状态段。
		prev.StateEpoch = ""
		prev.KeepWait = func(device, product string) bool {
			return next.Enabled && e.item.objectBand(device, product).ID == next.objectBand(device, product).ID
		}
	} else if next.Enabled && next.band("").ID == prev.StateEpoch {
		return nil
	}
	return c.runtime.Schedule(ctx, prev, at, false)
}

// Refresh 由每个副本周期调用；唤醒只加速，遗漏广播仍按同一水位补齐。
func (c *Catalog) Refresh(ctx context.Context, tenant string) error {
	v, err := c.loadTracked(ctx, tenant, true)
	if err != nil {
		return err
	}
	if err := c.sealDue(ctx, v); err != nil {
		return err
	}
	if !c.allowed(tenant, false) {
		return nil
	}
	rows, err := c.store.PendingSeeds(ctx, tenant, 500)
	if err != nil {
		return err
	}
	for _, seed := range rows {
		if err := c.activateSeed(ctx, v, seed); err != nil {
			return err
		}
	}
	return nil
}

func (c *Catalog) activateSeed(ctx context.Context, v *view, s Seed) error {
	q := workflow.Selection{TenantID: v.TenantID, BindingID: s.BindingID, DeviceID: s.ObjectID, At: s.At}
	var bs []workflow.Binding
	if s.Cancel {
		bs = v.previousSeed(s)
	} else {
		var err error
		bs, err = c.Select(ctx, q)
		if err != nil {
			return err
		}
	}
	return c.store.InTx(ctx, v.TenantID, func(ctx context.Context) error {
		claimed, err := c.store.CloseSeed(ctx, v.TenantID, s)
		if err != nil || !claimed {
			return err
		}
		if len(bs) != 1 || bs[0].ReleaseID != s.ReleaseID || bs[0].MembershipSegmentID != s.SegmentID {
			return nil
		}
		if s.Cancel {
			return c.runtime.Schedule(ctx, bs[0], s.At, false)
		}
		if err := c.Lock(ctx, v.TenantID, bs); err != nil {
			return err
		}
		return c.runtime.Schedule(ctx, bs[0], s.At, true)
	})
}

// previousSeed 只使用退组前最后一刻的已知成员段，防止晚到的取消影响新段。
// 停止旧等待不创建动作，无需在撤权后重新签出派发许可。
func (v *view) previousSeed(s Seed) []workflow.Binding {
	at := s.At.Add(-time.Microsecond)
	for _, e := range v.entries {
		b := e.item.Binding
		if e.release.ID != s.ReleaseID || b.ID != s.BindingID {
			continue
		}
		d, ok := v.scope.resolve(b.Selector, s.ObjectID, at)
		if !ok || d.ID != s.SegmentID {
			return nil
		}
		band := e.item.objectBand(s.ObjectID, d.Data.ProductID)
		if d.Data.Since.After(band.Since) {
			band.ID = d.ID
		}
		return []workflow.Binding{{
			TenantID: v.TenantID, RuleID: b.RuleID, BindingID: b.ID, ReleaseID: e.release.ID,
			DeviceID: s.ObjectID, MembershipSegmentID: d.ID, StateEpoch: band.ID, BindingRevision: b.Revision,
		}}
	}
	return nil
}
