//go:build integration

package workflow

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/dekstore"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/testutil"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

const (
	projectionBefore = "before_cas"
	projectionAfter  = "after_cas"
	projectionLate   = "late_cas"
)

// 子进程只连接父进程创建的独立测试库。口令和随机测试密钥仅走匿名管道。
type projectionAccess struct {
	AppDSN, PlatformDSN, DBPassword string
	Addr, Password                  string
	Key                             []byte
}

type projectionChild struct {
	Access                                 projectionAccess
	Point, StateKey                        string
	Now, ValidFrom                         time.Time
	TenantID, RuleID, ReleaseID, VersionID string
	Epoch, PolicyID                        string
	Source                                 wf.Member
	Grant                                  wf.Grant
}

func projectionLogin(t *testing.T, database *testutil.Database, vk *testutil.Valkey) projectionAccess {
	t.Helper()
	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)
	pwd := rand.Text()
	admin := vk.NewClient(t)
	require.NoError(t, admin.Do(t.Context(), "ACL", "SETUSER", "rule", "on", ">"+pwd,
		"~iot:rs:*", "+@connection", "+get", "+set", "+eval").Err())
	return projectionAccess{
		AppDSN: database.AppDSN, PlatformDSN: database.PlatformDSN, DBPassword: database.Password,
		Addr: vk.Addr, Password: pwd, Key: key,
	}
}

func (a *projectionAccess) pool(t *testing.T, name string, platform bool) *db.DB {
	t.Helper()
	cfg := db.DefaultConfig(name)
	cfg.DSN, cfg.Password = a.AppDSN, a.DBPassword
	if platform {
		cfg.DSN, cfg.AllowPlatform = a.PlatformDSN, true
	}
	conn, err := db.Open(t.Context(), cfg)
	require.NoError(t, err)
	return conn
}

func (a *projectionAccess) store(t *testing.T, pools *testkit.DB, clk *clock.Fake) *Store {
	t.Helper()
	ring, err := crypto.NewKeyring(1, map[uint32][]byte{1: a.Key})
	require.NoError(t, err)
	keys, err := dekstore.New("rule", pools.DEK, pools.Platform, clk, idgen.V7{})
	require.NoError(t, err)
	env, err := crypto.NewEnvelope(crypto.NewLocalKMS(ring), keys, clk, crypto.DefaultEnvelopeConfig())
	require.NoError(t, err)
	cfg := cache.DefaultConfig("rule")
	cfg.Addrs = []string{a.Addr}
	cfg.Username, cfg.Password, cfg.MaxRetries = "rule", a.Password, -1
	vk, err := cache.Open(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, vk.Close()) })
	return NewStore(Options{
		DB: pools.App, Env: env, Clock: clk, Cache: vk, ReplayPolicy: 1, WorkGuard: allowWork,
		Writer: outbox.NewWriter(outbox.WriterOptions{Service: "rule", Clock: clk}),
	})
}

func (a *projectionAccess) replica(t *testing.T, clk *clock.Fake) *Store {
	t.Helper()
	pools := &testkit.DB{
		App: a.pool(t, "rule", false), Platform: a.pool(t, "rule-platform", true),
		DEK: a.pool(t, "rule-dek", false),
	}
	t.Cleanup(pools.App.Close)
	t.Cleanup(pools.DEK.Close)
	t.Cleanup(pools.Platform.Close)
	return a.store(t, pools, clk)
}

func (c *projectionChild) instance(t *testing.T) *rig {
	t.Helper()
	clk := clock.NewFake(c.Now)
	store := c.Access.replica(t, clk)
	store.Cache.AddHook(&projectionHook{t: t, point: c.Point, key: c.StateKey})
	src := c.Source
	cat := &testCatalog{now: c.Now, b: wf.Binding{
		TenantID: c.TenantID, RuleID: c.RuleID, ReleaseID: c.ReleaseID, VersionID: c.VersionID,
		DeviceID: src.DeviceID, ProductID: src.ProductID, BindingID: src.BindingID,
		MembershipSegmentID: src.MembershipSegmentID, BindingRevision: src.BindingRevision,
		ModelVersion: src.ModelVersion, ScriptVersion: src.ScriptVersion,
		ValidFrom: c.ValidFrom, StateEpoch: c.Epoch, PolicyID: c.PolicyID, Grant: c.Grant,
		PolicyRevision: 1, CatalogGeneration: 1, ScopeRevision: 1, Members: []wf.Member{src}, Diagnostic: true,
	}}
	e := wf.New(wf.Dependencies{
		Store: store, Clock: clk, Catalog: cat,
		Internal: func(string) bool { return true }, External: func(string) bool { return true },
	})
	x := &rig{db: store, clk: clk, tenant: c.TenantID, cat: cat, engine: e}
	x.compile(t, monitor())
	return x
}

// TestProjectionCrashChild 只认父进程传来的测试身份。正常完成意味着指定提交窗口没有命中。
func TestProjectionCrashChild(t *testing.T) {
	c := testutil.CrashInput[projectionChild](t)
	x := c.instance(t)
	x.tick(t, wf.Settle)
	t.Fatal("结算已返回，未停在指定的缓存提交点")
}

type projectionHook struct {
	t          *testing.T
	point, key string
}

type projectionReceipt struct {
	Key      string
	Revision string
	Digest   [32]byte
	Result   int64
}

func (*projectionHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (*projectionHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// 只截取指定状态键、实际提交的第 2 修订。所有读、首次投影和回源命令仍到达真实 Valkey。
func (h *projectionHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		args := cmd.Args()
		if cmd.Name() != "eval" || len(args) != 6 || args[1] != putState || args[3] != h.key ||
			args[4] != fmt.Sprintf("%019d", 2) {
			return next(ctx, cmd)
		}
		h.stop(ctx, next, cmd)
		return nil
	}
}

func (h *projectionHook) stop(ctx context.Context, next redis.ProcessHook, cmd redis.Cmder) {
	plain, ok := cmd.Args()[5].([]byte)
	require.True(h.t, ok)
	p := projectionReceipt{Key: h.key, Revision: fmt.Sprint(cmd.Args()[4]), Digest: sha256.Sum256(plain), Result: -1}
	switch h.point {
	case projectionBefore:
		testutil.CrashPoint(h.point, p)
	case projectionLate:
		testutil.CrashReady(p)
		require.True(h.t, testutil.CrashResume[bool](h.t))
	case projectionAfter:
	default:
		h.t.Fatal("未知的缓存提交点")
	}
	require.NoError(h.t, next(ctx, cmd))
	result, ok := cmd.(*redis.Cmd)
	require.True(h.t, ok)
	n, err := result.Int64()
	require.NoError(h.t, err)
	p.Result = n
	testutil.CrashPoint(h.point, p)
}
