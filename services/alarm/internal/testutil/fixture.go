// Package testutil 为同一业务契约的内存单测和真实 PostgreSQL 集成测试提供确定性对端。
package testutil

import (
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

// Fixture 统一管理时间、原始授权、绑定回执和测试输入。
type Fixture struct {
	TimerBatches                                     []int
	ReceiptError                                     error
	Memory                                           *Memory
	Clock                                            *clock.Fake
	Engine                                           *biz.Engine
	User                                             *principal.Principal
	Product, Device, RouteID, Segment                string
	Managed                                          map[int64]biz.Binding
	Signals                                          map[int64]biz.Recovery
	Schedules                                        map[string]biz.Timer
	Releases                                         map[int64]biz.Release
	Proofs                                           map[string]biz.Proof
	FencesList                                       []biz.Fence
	Changes                                          []biz.Change
	GrantError, MemberError, ManageError, TimerError error
	Revoked                                          bool
	SecurityDenied                                   bool
	Limited                                          bool
	Denied                                           bool
}

// New 使用独立租户和可推进时钟，输入中的实体标识均为 UUIDv7。
func New() *Fixture {
	f := &Fixture{
		Clock: clock.NewFake(time.Date(2026, 12, 12, 8, 15, 0, 0, time.UTC)),
		User: &principal.Principal{
			ID: idgen.NewString(), TenantID: idgen.NewString(),
			Type: principal.TypeUser, DataScope: principal.ScopeAll,
		},
		Product: idgen.NewString(), Device: idgen.NewString(), RouteID: idgen.NewString(), Segment: idgen.NewString(),
		Managed: map[int64]biz.Binding{}, Signals: map[int64]biz.Recovery{}, Schedules: map[string]biz.Timer{},
		Releases: map[int64]biz.Release{}, Proofs: map[string]biz.Proof{},
	}
	gate, err := (rollout.Config{Internal: f.User.TenantID}).Compile("test")
	if err != nil {
		panic(err)
	}
	f.Memory = newMemory(f.User.TenantID)
	f.Engine = &biz.Engine{
		Store: f.Memory, Exports: f.Memory,
		Gate:  gate,
		Clock: f.Clock, Peers: f, Notes: f, Push: f,
		Config: biz.Config{
			Publish: true, Notify: true, Export: true, PolicyLimit: 1000, OverrideLimit: 500,
			GapLimit: 128, WaitingLimit: 10000,
			Storm: biz.Storm{Window: 20 * time.Second, Threshold: 20}, ActiveExports: 3,
			DailyExports: 20, MaxRows: 100000,
			Lease: 15 * time.Second, GapTimeout: 2 * time.Second, ManualAfter: 24 * time.Hour,
			OverdueGrace: 5 * time.Second,
			Retention:    180 * 24 * time.Hour, ClaimSize: 100,
		},
	}
	return f
}

// Context 测试使用的直接租户用户。
func (f *Fixture) Context(t *testing.T) context.Context {
	t.Helper()
	return principal.WithPrincipal(t.Context(), f.User)
}

// Command 模拟经认证且摘要固定的调用。
func (f *Fixture) Command(id, entity, action string) biz.Command {
	req := uuid.NewV4().String()
	hash := sha256.Sum256([]byte(req))
	return biz.Command{
		TenantID: f.User.TenantID, Actor: "user:" + f.User.ID, Entity: entity, Action: action, ID: id,
		Method: "/iot.alarm.v1.AlarmService/" + action, Permission: "alarm:alarm:read", RequestID: req, Digest: hash[:],
	}
}

// Definition 是带有触发和自动恢复的冷柜策略。
func (f *Fixture) Definition() biz.Definition {
	return biz.Definition{
		DisplayName: "冷柜-" + idgen.NewString(), Level: 3, Route: biz.Route{
			ID:       f.RouteID,
			Revision: 1,
		}, NotifyClear: true,
		Spec: biz.Spec{
			Kind: biz.Threshold, ModelVersion: 1, Identifier: "temperature", ProductID: f.Product,
			Unit: "°C", DeviceIDs: []string{f.Device},
			Parameters: biz.Parameters{
				Threshold: new(8.0), ClearThreshold: new(5.0), MaxGap: new(90 * time.Second),
				RaiseAfter: new(300 * time.Second), ClearAfter: new(60 * time.Second), Lateness: new(time.Duration(0)),
			},
		},
	}
}

// Create 保存一份草稿。
func (f *Fixture) Create(t *testing.T, k biz.ResourceKind, d biz.Definition) biz.Resource {
	t.Helper()
	edit := biz.Edit{Kind: k, Create: true, Update: func(out *biz.Definition) error { *out = d; return nil }}
	r, err := f.Engine.EditConfig(f.Context(t), f.Command("", string(k), "created"), edit)
	OK(t, err)
	return r
}

// Publish 先保存目标修订，再以实际工作队列推进同步。
func (f *Fixture) Publish(t *testing.T, r biz.Resource) biz.Resource {
	t.Helper()
	cmd := f.Command(r.ID, string(r.Kind), "published")
	result, err := f.Engine.Publish(f.Context(t), cmd, biz.Publication{Kind: r.Kind, Expected: r.Revision})
	OK(t, err)
	require.Positive(t, result.Desired)
	f.Drain(t)
	out, err := f.Engine.GetConfig(f.Context(t), cmd, r.Kind)
	OK(t, err)
	return out
}

// Drain 推进当前时刻内已就绪的工作，不等待未来定时器。
func (f *Fixture) Drain(t *testing.T) {
	t.Helper()
	for range 40 {
		work, err := f.Engine.Claim(t.Context())
		OK(t, err)
		if len(work) == 0 {
			return
		}
		var timers []biz.Work
		for idx := range work {
			w := work[idx]
			if w.Kind == biz.TimerWork {
				timers = append(timers, w)
				continue
			}
			OK(t, f.Engine.Process(t.Context(), w))
		}
		if len(timers) > 0 {
			OK(t, f.Engine.ProcessTimers(t.Context(), timers))
		}
	}
	t.Fatal("当前时刻任务没有收敛")
}

// Signal 构造一份可由真实交接流程回查的受信动作。
func (f *Fixture) Signal(p biz.Resource, seq int64, kind biz.SignalKind) biz.Signal {
	now := f.Clock.Now()
	b, v := f.Managed[p.Active], f.Releases[p.Active]
	action, mid := idgen.NewString(), idgen.NewString()
	return biz.Signal{
		TenantID: f.User.TenantID, ActionID: action, PolicyID: p.ID, PolicyRevision: p.Active, BindingID: b.BindingID,
		VersionID: b.VersionID, ScopeRevision: 1, SegmentID: f.Segment, Grant: v.Grant,
		Object: biz.Object{ProductID: f.Product, DeviceID: f.Device}, Sequence: seq, Kind: kind,
		Cause: biz.Cause{Mid: mid, RootMid: mid, CausationMid: mid, Hop: 1}, EventTime: now, ReceiveTime: now,
		Evidence: biz.Evidence{
			Kind: v.Definition.Spec.Kind, Identifier: v.Definition.Spec.Identifier,
			Reason: "SAMPLE", Count: 6,
		},
	}
}

// Apply 模拟 rule 的登记动作。
func (f *Fixture) Apply(t *testing.T, s biz.Signal) biz.Result {
	t.Helper()
	c := f.Command(s.ActionID, "signal", "applied")
	f.Signals[s.Sequence] = biz.Recovery{Signal: s, RequestID: c.RequestID}
	r, err := f.Engine.Apply(f.Context(t), c, s)
	OK(t, err)
	return r
}

// OK 为封装的数据库错误给出第一层底层原因。
func OK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		if x, ok := err.(interface{ Unwrap() error }); ok {
			t.Fatalf("操作失败 %v，原因为 %v", err, x.Unwrap())
		}
		t.Fatal(err)
	}
}

// Grant 模拟 IAM 当前及原始三代权限。
func (f *Fixture) Grant(_ context.Context, g biz.GrantCheck) (biz.Scope, error) {
	if f.SecurityDenied && slices.Contains(g.Permissions, "alarm:security:read") {
		return biz.Scope{}, biz.ErrDenied
	}
	if f.GrantError != nil {
		return biz.Scope{}, f.GrantError
	}
	grant := biz.Grant{
		Permissions: g.Permissions, AuthorizerID: g.AuthorizerID,
		TenantEpoch: 1, GrantEpoch: 1, PrincipalEpoch: 1,
	}
	if g.Expected != nil {
		grant.ID = g.Expected.ID
	}
	if f.Revoked {
		grant.GrantEpoch++
	}
	scope := principal.ScopeAll
	if f.Limited {
		scope = principal.ScopeSelf
	}
	return biz.Scope{Grant: grant, DataScope: scope, ValidUntil: f.Clock.Now().Add(5 * time.Second)}, nil
}

// Visible 仅隐藏测试约定的不可见对象。
func (f *Fixture) Visible(_ context.Context, _ string, _ biz.Scope, ids []string) ([]string, error) {
	if f.Denied {
		return nil, nil
	}
	return ids, nil
}

// VerifyDefinition 返回实际显式设备个数。
func (f *Fixture) VerifyDefinition(_ context.Context, _ string, _ biz.Scope, s biz.Spec) (biz.Population, error) {
	return biz.Population{Objects: int64(len(s.DeviceIDs))}, nil
}

// VerifyUsers 模拟租户排班成员检查。
func (f *Fixture) VerifyUsers(context.Context, string, []string) error { return f.MemberError }

// Route 返回已审批通知有效期。
func (f *Fixture) Route(_ context.Context, _ string, r biz.Route) (biz.Route, error) {
	r.TTL = time.Hour
	return r, nil
}

// Manage 冻结唯一绑定并支持相同修订的对账查询。
func (f *Fixture) Manage(_ context.Context, r biz.Release, lookup bool) (biz.Binding, error) {
	if f.ManageError != nil {
		return biz.Binding{}, f.ManageError
	}
	if b, ok := f.Managed[r.Revision]; ok {
		return b, nil
	}
	if lookup {
		return biz.Binding{}, biz.ErrNotFound
	}
	b := biz.Binding{
		PolicyID: r.ResourceID, BindingID: idgen.NewString(), VersionID: idgen.NewString(),
		ReleaseID: idgen.NewString(),
		State:     biz.Active, Revision: r.Revision, Expected: r.Revision,
		Active: r.Revision, EffectiveAt: f.Clock.Now(),
	}
	if r.Disable {
		b.State, b.Active = biz.Disabled, 0
	}
	f.Managed[r.Revision], f.Releases[r.Revision] = b, r
	return b, nil
}

// Fences 返回原始交接清单。
func (f *Fixture) Fences(_ context.Context, v biz.Release) (biz.FencePage, error) {
	return biz.FencePage{Previous: v.Previous, Fences: f.FencesList}, nil
}

// Members 判断原始动作的连续成员资格。
func (f *Fixture) Members(_ context.Context, _, _ string, _ int64, refs []biz.Member) ([]bool, error) {
	out := make([]bool, len(refs))
	for i := range out {
		out[i] = !f.Denied
	}
	return out, f.MemberError
}

// Recover 只回放已登记的原动作。
func (f *Fixture) Recover(_ context.Context, _ string, s biz.Signal) (biz.Recovery, error) {
	v, ok := f.Signals[s.Sequence]
	if !ok {
		return v, biz.ErrNotFound
	}
	return v, nil
}

// Simulate 使用捕获端口声明拟信号，不执行写入。
func (f *Fixture) Simulate(context.Context, biz.Release, []biz.Sample, time.Time) (biz.Simulation, error) {
	return biz.Simulation{Diagnostics: []string{"CHECKED"}}, nil
}

// RegisterTimers 保持定时意图的稳定代次与登记标识。
func (f *Fixture) RegisterTimers(_ context.Context, timers []biz.Timer, cancel bool) ([]biz.Timer, error) {
	f.TimerBatches = append(f.TimerBatches, len(timers))
	if f.TimerError != nil {
		return nil, f.TimerError
	}
	out := slices.Clone(timers)
	for i := range out {
		t := &out[i]
		t.State, t.FireID = biz.Registered, idgen.NewString()
		if cancel {
			t.State = biz.Canceled
		}
		f.Schedules[t.Key] = *t
	}
	return out, nil
}

// CheckTimer 仅使用事先注入的权威证明。
func (f *Fixture) CheckTimer(_ context.Context, t biz.Timer) (biz.Proof, error) {
	v, ok := f.Proofs[t.Key]
	if !ok {
		return v, biz.ErrNotFound
	}
	return v, nil
}

// Receipt 模拟 notify 的带修订回执。
func (f *Fixture) Receipt(_ context.Context, n biz.Notification, _ string) (biz.Receipt, error) {
	if f.ReceiptError != nil {
		return biz.Receipt{}, f.ReceiptError
	}
	return biz.Receipt{
		ActionID: n.ActionID, NotificationID: n.ID, BusinessKey: n.BusinessKey, RouteID: n.Route.ID,
		RouteRevision: n.Route.Revision, Revision: n.Delivery.Revision + 1,
		State: "DELIVERED", UpdatedAt: f.Clock.Now(),
	}, nil
}

// Committed 记录提交后的提示。
func (f *Fixture) Committed(_ context.Context, _ string, c biz.Change) {
	f.Changes = append(f.Changes, c)
}

// Seal 用于只核实端口调用顺序的单元测试。
func (f *Fixture) Seal(_ context.Context, tenant, id, text string) ([]byte, int, error) {
	return []byte(fmt.Sprintf("%s/%s/%s", tenant, id, text)), 1, nil
}

// Open 只允许与原记录相同的租户和主键。
func (f *Fixture) Open(_ context.Context, tenant, id string, b []byte, version int) (string, error) {
	key := tenant + "/" + id + "/"
	if version != 1 || len(b) <= len(key) || string(b[:len(key)]) != key {
		return "", biz.ErrInvalid
	}
	return string(b[len(key):]), nil
}

// VerifySilence 模拟目标当前范围被撤回。
func (f *Fixture) VerifySilence(context.Context, string, biz.Scope, biz.Spec, []string) error {
	if f.Denied {
		return biz.ErrPolicy
	}
	return nil
}
