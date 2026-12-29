//go:build integration

package workflow

import (
	"context"
	"crypto/rand"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/dekstore"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/rulecommand"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/pkg/testutil"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

const branchesPoint = "fan_done_siblings_claimed"

type branchConfig struct {
	DSN, Password       string
	Key                 []byte
	At                  time.Time
	Binding             wf.Binding
	Route, Bucket, Hook string
}

type branchProof struct {
	Execution, Fan string
	Held           map[string]int64
}

func branchSecret(t *testing.T) []byte {
	t.Helper()
	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)
	return key
}

// 测试容器中使用与生产相同的分组角色和登录策略，eval 与出站工作池保持独立。
func branchPools(t *testing.T, clk clock.Clock) (*testkit.DB, *db.DB) {
	t.Helper()
	ctx := t.Context()
	pg, err := testutil.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	d := pg.NewDatabase(t)
	admin, err := pgx.Connect(ctx, pg.AdminDSNFor(t, d.Name))
	require.NoError(t, err)
	_, err = admin.Exec(ctx, "CREATE ROLE rule_sink_app NOLOGIN NOBYPASSRLS")
	require.NoError(t, err)
	_, err = admin.Exec(ctx, "CREATE ROLE rule_sink_north LOGIN IN ROLE rule_sink_app PASSWORD '"+d.Password+"'")
	require.NoError(t, err)
	require.NoError(t, admin.Close(ctx))
	pools := testkit.NewDB(t, d, "rule_sink_app", clk)
	login := strings.Replace(d.AppDSN, d.AppRole(), "rule_sink_north", 1)
	return pools, branchPool(t, clk, login, d.Password)
}

func branchPool(t *testing.T, clk clock.Clock, dsn, password string) *db.DB {
	t.Helper()
	cfg := db.DefaultConfig("rule-crash")
	cfg.DSN, cfg.Password = dsn, password
	conn, err := db.Open(t.Context(), cfg, db.WithClock(clk))
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	return conn
}

func branchStore(t *testing.T, clk clock.Clock, app, keys *db.DB, key []byte) *Store {
	t.Helper()
	ring, err := crypto.NewKeyring(1, map[uint32][]byte{1: key})
	require.NoError(t, err)
	vault, err := dekstore.New("rule", keys, nil, clk, idgen.V7{})
	require.NoError(t, err)
	env, err := crypto.NewEnvelope(crypto.NewLocalKMS(ring), vault, clk, crypto.DefaultEnvelopeConfig())
	require.NoError(t, err)
	writer := outbox.NewWriter(outbox.WriterOptions{Service: "rule", Clock: clk})
	rec, err := audit.NewRecorder("rule", writer, audit.WithClock(clk))
	require.NoError(t, err)
	return NewStore(Options{DB: app, Env: env, Clock: clk, Audit: rec, Writer: writer, WorkGuard: allowWork})
}

func branchPlan(c *branchConfig) re.Definition {
	fan := re.Action{Kind: re.SetProperty, Method: "speed", Target: "current", Inputs: []re.Assignment{{
		Key: "speed", Type: re.Int, Literal: &re.Value{Type: re.Int, Int: 42},
	}}}
	sink := func(id string) re.Action {
		return re.Action{Kind: re.Sink, Target: id, Revision: 1, Inputs: []re.Assignment{{
			Key: "temperature", Type: re.Double, Literal: &re.Value{Type: re.Double, Double: 31.25},
		}}}
	}
	fork := &re.Fork{JoinID: "join"}
	nodes := []re.Node{{ID: "all", Version: 1, Fork: fork}}
	add := func(id string, a re.Action) {
		fork.Paths = append(fork.Paths, re.Case{ID: "path_" + id, Next: id})
		a.Next, a.Completion = "join", wf.Succeeded
		nodes = append(nodes, re.Node{ID: id, Version: 1, Action: &a})
	}
	add("fan", fan)
	add("notice", re.Action{Kind: re.Notify, Target: c.Route, Revision: 1})
	add("archive", sink(c.Bucket))
	add("forward", sink(c.Hook))
	nodes = append(nodes, re.Node{ID: "join", Version: 1, Join: &re.Join{
		SourceID: "all", Mode: "ALL_SUCCESS", Timeout: 15 * time.Minute, Next: "end",
	}}, re.Node{ID: "end", Version: 1, Stop: &re.Stop{}})
	return definition(nodes...)
}

type fanPipe struct {
	commandv1.InternalServiceClient
	t *testing.T
}

func (f fanPipe) IssueRuleCommand(_ context.Context, r *commandv1.IssueRuleCommandRequest, _ ...grpc.CallOption) (
	*commandv1.IssueRuleCommandResponse, error,
) {
	raw, err := proto.Marshal(r)
	if err != nil {
		return nil, err
	}
	testutil.CrashReady(raw)
	reply := new(commandv1.IssueRuleCommandResponse)
	err = proto.Unmarshal(testutil.CrashResume[[]byte](f.t), reply)
	return reply, err
}

// TestBranchesCrashChild 使用独立时钟、密钥缓存和 PG 连接，仅在父进程授予的测试库中运行。
func TestBranchesCrashChild(t *testing.T) {
	c := testutil.CrashInput[branchConfig](t)
	clk := clock.NewFake(c.At.Add(time.Second))
	s := branchStore(t, clk, branchPool(t, clk, c.DSN, c.Password), branchPool(t, clk, c.DSN, c.Password), c.Key)
	cat := &testCatalog{now: clk.Now(), b: c.Binding}
	engine := wf.New(wf.Dependencies{
		Clock: clk, Store: s, Catalog: cat,
		Internal: func(string) bool { return true }, External: func(string) bool { return true },
		Remote: &Remote{Clock: clk, Command: fanPipe{t: t}},
	})
	x := &rig{db: s, clk: clk, cat: cat, engine: engine, tenant: c.Binding.TenantID}
	x.compile(t, branchPlan(&c))
	a := x.claim(t, "COMMAND")
	waiting, err := s.Claim(t.Context(), x.tenant, "RECEIPT", 4)
	require.NoError(t, err)
	require.Len(t, waiting, 3)
	require.NoError(t, engine.Deliver(t.Context(), a))
	fan, err := s.Action(t.Context(), x.tenant, a.View.ID)
	require.NoError(t, err)
	require.Equal(t, wf.Succeeded, fan.View.Status)
	p := branchProof{Execution: a.View.ExecutionID, Fan: fan.View.ID, Held: map[string]int64{}}
	for i := range waiting {
		p.Held[waiting[i].View.ID] = waiting[i].Lease
	}
	testutil.CrashPoint(branchesPoint, p)
}

// branchRun 是一轮独立租户及四份真实动作的原始清单。
type branchRun struct {
	*rig
	config      branchConfig
	run         wf.RunRequest
	executionID string
	original    map[string]wf.Action
	sinks       *branchSinks
	receiver    *branchReceiver
}

func TestBranchesCrash(t *testing.T) {
	clk := clock.NewFake(clock.Real().Now().UTC().Truncate(time.Millisecond))
	pools, worker := branchPools(t, clk)
	for i := range 3 {
		t.Run(fmt.Sprintf("round_%d", i+1), func(t *testing.T) {
			b := newBranchRun(t, pools, worker, clk)
			proof := b.interrupt(t)
			b.recover(t, proof)
			b.retryNotice(t)
			b.checkFinal(t)
		})
	}
}

func newBranchRun(t *testing.T, pools *testkit.DB, worker *db.DB, clk *clock.Fake) *branchRun {
	t.Helper()
	c := branchConfig{
		DSN: pools.Database.AppDSN, Password: pools.Database.Password,
		Key: branchSecret(t), Route: uid(), At: clk.Now(),
	}
	s := branchStore(t, clk, pools.App, pools.DEK, c.Key)
	x := newRig(t, s, clk)
	x.device()
	binding := &x.cat.b
	permissions := append(commandPermissions("command:property:set"), "notify:route:use", "rule:sink:use")
	slices.Sort(permissions)
	binding.Grant.Permissions = slices.Compact(permissions)
	s.Targets = target(x.tenant, binding.ProductID, "set", "speed")
	c.Binding = *binding
	z := newBranchSinks(t, x, worker)
	c.Bucket, c.Hook = z.bucket.ID, z.hook.ID
	x.compile(t, branchPlan(&c))
	run := x.request()
	run.DeviceID, run.ProductID = binding.DeviceID, binding.ProductID
	v, err := x.engine.Run(t.Context(), run)
	require.NoError(t, err)
	require.Equal(t, wf.Waiting, v.Status)
	require.Equal(t, 4, v.ActionCount)
	b := &branchRun{rig: x, config: c, run: run, executionID: v.ID, sinks: z}
	b.original = b.actions(t)
	for id, targetID := range map[string]string{
		"fan": binding.DeviceID, "notice": c.Route, "archive": c.Bucket, "forward": c.Hook,
	} {
		a := b.original[id]
		require.Empty(t, a.PreparationFailure, id)
		require.Equal(t, targetID, a.Dispatch.DestinationID)
		require.Equal(t, binding.Grant.ID, a.Dispatch.Grant.ID)
		require.Equal(t, run.MID, a.Dispatch.RootMID)
		require.Equal(t, run.MID, a.Dispatch.InputMID)
	}
	b.receiver = newBranchReceiver(t, b)
	return b
}

func (b *branchRun) actions(t *testing.T) map[string]wf.Action {
	t.Helper()
	ctx := t.Context()
	views, err := b.engine.ListActions(ctx, wf.Query{
		TenantID: b.tenant, ExecutionID: b.executionID, All: true, Limit: 20,
	})
	require.NoError(t, err)
	require.Len(t, views, 4)
	out := make(map[string]wf.Action, len(views))
	for i := range views {
		a, e := b.db.Action(ctx, b.tenant, views[i].ID)
		require.NoError(t, e)
		require.NotContains(t, out, a.View.NodeID)
		out[a.View.NodeID] = a
	}
	return out
}

// 父进程接收设备命令，依据已经提交的原始动作强核。应答返回后等待子进程完成事务再终止。
func (b *branchRun) interrupt(t *testing.T) branchProof {
	t.Helper()
	ctx := t.Context()
	p := testutil.StartCrash(t, "TestBranchesCrashChild", branchesPoint, b.config)
	var wire []byte
	p.Ready(t, &wire)
	req := new(commandv1.IssueRuleCommandRequest)
	require.NoError(t, proto.Unmarshal(wire, req))
	a := b.original["fan"]
	hash, err := rulecommand.Digest(req)
	require.NoError(t, err)
	require.Equal(t, a.RequestHash, hash[:])
	require.Equal(t, a.View.ID, req.GetActionId())
	require.Equal(t, b.run.MID, req.GetRootMid())
	require.Equal(t, float64(42), req.GetSet().GetProperties().GetFields()["speed"].GetNumberValue())
	permit, err := b.engine.AuthorizeCommandDispatch(ctx, b.tenant, a.View.ID, b.run.DeviceID, b.run.VersionID, hash[:])
	require.NoError(t, err)
	require.Equal(t, b.config.Binding.Grant.ID, permit.Grant.ID)
	now := timestamppb.New(b.config.At.Add(time.Second))
	reply := &commandv1.IssueRuleCommandResponse{
		State: commandv1.Command_STATE_SUCCEEDED, CommandMid: uid(), Revision: 2, TerminalRevision: new(int64(2)),
		DeviceId: req.GetDeviceId(), VersionId: req.GetVersionId(), Attempts: 1, Answered: true, CreateTime: now,
		SentTime: now, DeliveredTime: now, FinishTime: now,
	}
	b.receiver.record(t, "device", a.View.ID, hash)
	raw, err := proto.Marshal(reply)
	require.NoError(t, err)
	p.Resume(t, raw)
	var proof branchProof
	p.Wait(t, &proof)
	require.Equal(t, b.executionID, proof.Execution)
	require.Equal(t, a.View.ID, proof.Fan)
	require.Len(t, proof.Held, 3)
	before := b.actions(t)
	fan := before["fan"].View
	require.Equal(t, wf.Succeeded, fan.Status)
	require.Equal(t, reply.GetCommandMid(), fan.DownstreamID)
	for _, node := range []string{"notice", "archive", "forward"} {
		sibling := before[node]
		require.Equal(t, b.original[node].View.Status, sibling.View.Status)
		require.Equal(t, int64(1), proof.Held[sibling.View.ID])
		require.Equal(t, proof.Held[sibling.View.ID], sibling.Lease)
	}
	p.Kill(t)
	return proof
}

func (b *branchRun) recover(t *testing.T, proof branchProof) {
	t.Helper()
	ctx := t.Context()
	b.engine.Remote = &Remote{Clock: b.clk, Command: b.receiver, Notify: b.receiver}
	b.clk.Advance(2 * time.Second)
	b.cat.now = b.db.now()
	b.noWork(t, "COMMAND")
	b.noWork(t, "RECEIPT")
	v, err := b.engine.Run(ctx, b.run)
	require.NoError(t, err)
	require.Equal(t, b.executionID, v.ID)
	b.clk.Advance(time.Minute)
	b.cat.now = b.db.now()
	b.sinks.accept(t, b)
	resumed, err := b.db.Claim(ctx, b.tenant, "RECEIPT", 8)
	require.NoError(t, err)
	require.Len(t, resumed, 3)
	for i := range resumed {
		a := &resumed[i]
		require.Contains(t, proof.Held, a.View.ID)
		require.Equal(t, proof.Held[a.View.ID]+1, a.Lease)
		require.NoError(t, b.engine.Deliver(ctx, *a))
	}
	b.sinks.deliver(t, b)
	b.clk.Advance(2 * time.Second)
	b.cat.now = b.db.now()
	settled, err := b.db.Claim(ctx, b.tenant, "RECEIPT", 8)
	require.NoError(t, err)
	require.Len(t, settled, 2)
	for i := range settled {
		require.Equal(t, re.Sink, settled[i].Intent.Kind)
		require.NoError(t, b.engine.Deliver(ctx, settled[i]))
	}
	now := b.actions(t)
	for node, want := range map[string]string{
		"fan": wf.Succeeded, "archive": wf.Succeeded, "notice": wf.Failed, "forward": wf.Unknown,
	} {
		require.Equal(t, want, now[node].View.Status, node)
	}
	require.True(t, now["notice"].View.Retryable)
	require.False(t, now["forward"].View.Retryable)
	require.Equal(t, wf.Unknown, b.execution(t, b.executionID).Status)
}

func (b *branchRun) noWork(t *testing.T, class string) {
	t.Helper()
	actions, err := b.db.Claim(t.Context(), b.tenant, class, 8)
	require.NoError(t, err)
	require.Empty(t, actions)
}
