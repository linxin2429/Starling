//go:build integration

package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/dekstore"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/latest"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// 进程间只传部署所需的临时资源和冻结的目录标识，决策、动作及其请求 ID 由正式引擎产生。
type decisionCase struct {
	App, Platform, Password, Bus, Valkey, CachePassword      string
	KEK                                                      []byte
	At                                                       time.Time
	Phase, Epoch, Tenant, Product, Source, Other, MID, Route string
	Command, Notice                                          decisionBinding
}

type decisionBinding struct {
	Rule, Binding, Version, Release, Epoch, Grant, Authorizer, Segment, Dependency string
}

func newDecisionBinding() decisionBinding {
	return decisionBinding{
		Rule: uid(), Binding: uid(), Version: uid(), Release: uid(), Epoch: uid(), Grant: uid(),
		Authorizer: uid(), Segment: uid(), Dependency: uid(),
	}
}

func (c *decisionCase) cache(t *testing.T) *cache.Client {
	t.Helper()
	cfg := cache.DefaultConfig("rule-decision")
	cfg.Addrs, cfg.Password, cfg.MaxRetries = []string{c.Valkey}, c.CachePassword, -1
	client, err := cache.Open(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	return client
}

func decisionProjection(t *testing.T, client *cache.Client, epoch string) Projection {
	t.Helper()
	id, err := idgen.Parse(epoch)
	require.NoError(t, err)
	reader, err := latest.NewRuleReader(client, id)
	require.NoError(t, err)
	return Projection{Reader: reader}
}

func (c *decisionCase) writeLatest(t *testing.T, client *cache.Client, reading int64, offset time.Duration) {
	t.Helper()
	ctx := t.Context()
	epoch, err := idgen.Parse(c.Epoch)
	require.NoError(t, err)
	writer, err := latest.NewProofWriter(client, epoch)
	require.NoError(t, err)
	u := latest.Update{MID: idgen.New(), ModelVersion: 1, ReceiveTime: c.At.Add(offset)}
	u.TenantID, err = idgen.Parse(c.Tenant)
	require.NoError(t, err)
	u.DeviceID, err = idgen.Parse(c.Other)
	require.NoError(t, err)
	u.ProductID, err = idgen.Parse(c.Product)
	require.NoError(t, err)
	if offset == -3*time.Second {
		fill := writer.Apply(ctx, []latest.Update{u})[0]
		require.NoError(t, fill.Err)
		require.NoError(t, writer.MarkProofBackfilled(ctx, u.TenantID, u.DeviceID, nil,
			latest.BackfillEvidence{FillID: fill.FillID, HistoryComplete: true, CheckpointReady: true}))
		u.MID = idgen.New()
	}
	u.Points = []*eventv1.PropertyPoint{{
		PropertyId: "rpm", RuleEligible: new(true), SampleTime: timestamppb.New(u.ReceiveTime),
		Value: &eventv1.PropertyValue{Value: &eventv1.PropertyValue_IntValue{IntValue: reading}},
	}}
	require.NoError(t, writer.Apply(ctx, []latest.Update{u})[0].Err)
	got, err := decisionProjection(t, client, c.Epoch).Read(ctx, c.Tenant, map[string][]string{c.Other: {"rpm"}})
	require.NoError(t, err)
	require.Equal(t, reading, got[c.Other]["rpm"].Reading.Value.Int)
	require.True(t, got[c.Other]["rpm"].Reading.Proven)
}

// 案例使用两条同时适用的规则。窗口只读本设备，通知规则另取一台设备已证明的最新属性。
func (c *decisionCase) bindings(t *testing.T) []wf.Binding {
	t.Helper()
	trigger := re.Trigger{Kind: re.Property, Primary: "temp", Fields: []string{"temp"}}
	command := re.Definition{
		FormatVersion: 1, Trigger: trigger, EntryID: "monitor",
		Reads: []re.Read{{Alias: "t", Kind: re.Point, Path: "temp", Type: re.Double}},
		Nodes: []re.Node{
			{ID: "monitor", Version: 1, Window: &re.Window{
				Kind: re.Hold, Lateness: new(time.Duration(0)), Enter: "obs.t >= 8.0", Exit: "obs.t <= 3.0",
				OnEnter: "set", OnExit: "end",
			}},
			{ID: "set", Version: 1, Action: &re.Action{
				Kind: re.SetProperty, Target: "current", Method: "speed",
				Inputs: []re.Assignment{{Key: "speed", Type: re.Int, Literal: &re.Value{Type: re.Int, Int: 42}}},
			}},
			{ID: "end", Version: 1, Stop: &re.Stop{}},
		},
	}
	notice := re.Definition{
		FormatVersion: 1, Trigger: trigger, EntryID: "send",
		Reads: []re.Read{
			{Alias: "t", Kind: re.Point, Path: "temp", Type: re.Double},
			{Alias: "speed", Kind: re.Latest, DeviceID: c.Other, Path: "rpm", Type: re.Int, MaxAge: time.Minute},
		},
		Nodes: []re.Node{{ID: "send", Version: 1, Action: &re.Action{
			Kind: re.Notify, Target: c.Route, Revision: 1,
			Inputs: []re.Assignment{{Key: "speed", Type: re.Int, Expression: "obs.speed"}},
		}}},
	}
	return []wf.Binding{c.bind(t, c.Command, command), c.bind(t, c.Notice, notice)}
}

func (c *decisionCase) bind(t *testing.T, id decisionBinding, d re.Definition) wf.Binding {
	t.Helper()
	plan, ds := re.Compile(t.Context(), d, re.Schema{}, re.Capabilities{})
	require.Empty(t, ds)
	require.NotNil(t, plan)
	params, ds := plan.Bind(nil, nil)
	require.Empty(t, ds)
	b := wf.Binding{
		TenantID: c.Tenant, DeviceID: c.Source, ProductID: c.Product, RuleID: id.Rule, BindingID: id.Binding,
		ReleaseID: id.Release, VersionID: id.Version, StateEpoch: id.Epoch, MembershipSegmentID: id.Segment,
		BindingRevision: 1, CatalogGeneration: 1, ScopeRevision: 1, ValidFrom: c.At.Add(-time.Hour),
		ModelVersion: 1, ScriptVersion: 1, Plan: plan, Definition: d, Parameters: params,
		Grant: wf.Grant{
			ID: id.Grant, AuthorizerID: id.Authorizer, PrincipalType: "USER",
			TenantEpoch: 1, PrincipalEpoch: 1, GrantEpoch: 1, OrgTreeVersion: 1,
			Permissions: commandPermissions("command:property:set"),
		},
		Members: []wf.Member{{
			DeviceID: c.Source, ProductID: c.Product, Role: "SOURCE", ModelVersion: 1, ScriptVersion: 1,
			BindingID: id.Binding, BindingRevision: 1, MembershipSegmentID: id.Segment,
		}},
	}
	if id == c.Notice {
		b.Members = append(b.Members, wf.Member{
			DeviceID: c.Other, ProductID: c.Product, Role: "LATEST", ModelVersion: 1, ScriptVersion: 1,
			BindingID: id.Binding, BindingRevision: 1, MembershipSegmentID: id.Dependency,
		})
	}
	return b
}

type decisionCatalog struct {
	*testCatalog
	bindings []wf.Binding
}

func (c *decisionCatalog) Select(_ context.Context, q wf.Selection) ([]wf.Binding, error) {
	if q.VersionID != "" {
		for i := range c.bindings {
			if c.bindings[i].VersionID == q.VersionID {
				return c.bindings[i : i+1], nil
			}
		}
		return nil, nil
	}
	return c.bindings, nil
}

// 每个副本从同一测试密钥和持久化 DEK 重新打开信封，不能跨进程共享内存状态或动作。
func (c *decisionCase) instance(t *testing.T, app, dek, platform *db.DB, client *cache.Client) *rig {
	t.Helper()
	clk := clock.NewFake(c.At)
	keys, err := crypto.NewKeyring(1, map[uint32][]byte{1: c.KEK})
	require.NoError(t, err)
	store, err := dekstore.New("rule", dek, platform, clk, idgen.V7{})
	require.NoError(t, err)
	env, err := crypto.NewEnvelope(crypto.NewLocalKMS(keys), store, clk, crypto.DefaultEnvelopeConfig())
	require.NoError(t, err)
	s := NewStore(Options{
		DB: app, Env: env, Clock: clk, Writer: outbox.NewWriter(outbox.WriterOptions{Service: "rule", Clock: clk}),
		Targets: target(c.Tenant, c.Product, "set", "speed"), WorkGuard: allowWork,
	})
	bs := c.bindings(t)
	cat := &decisionCatalog{testCatalog: &testCatalog{now: c.At, b: bs[0]}, bindings: bs}
	allowed := func(id string) bool { return id == c.Tenant }
	e := wf.New(wf.Dependencies{
		Internal: allowed, External: allowed, Store: s, Clock: clk, Catalog: cat,
		Latest: decisionProjection(t, client, c.Epoch),
	})
	return &rig{db: s, clk: clk, cat: cat.testCatalog, engine: e, tenant: c.Tenant}
}
