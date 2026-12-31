//go:build integration

package data

import (
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/dekstore"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/data/tenantlist"
	wd "github.com/linxin2429/Starling/services/rule/internal/data/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

// A 沿用旧状态，B 在第二版变更计时参数，C 的旧动作处在等待额度、尚未编号的阶段。
type releaseIDs struct {
	Tenant, User, Policy, Product, A, B, C string
}

func newReleaseIDs() releaseIDs {
	return releaseIDs{
		Tenant: idgen.NewString(), User: idgen.NewString(), Policy: idgen.NewString(),
		Product: idgen.NewString(), A: idgen.NewString(), B: idgen.NewString(), C: idgen.NewString(),
	}
}

func (i releaseIDs) devices() []string {
	ids := []string{i.A, i.B, i.C}
	slices.Sort(ids)
	return ids
}

func (i releaseIDs) policy(rev int64) catalog.Policy {
	request := idgen.NewString()
	overrides := map[string]catalog.Settings{i.C: {FirstGrace: new(6 * time.Second)}}
	if rev == 2 {
		overrides[i.B] = catalog.Settings{RaiseAfter: new(8 * time.Second), FirstGrace: new(8 * time.Second)}
	}
	return catalog.Policy{
		Change: catalog.Change{
			Actor:     catalog.Actor{TenantID: i.Tenant, ID: i.User, Type: "USER", All: true, Direct: true},
			RequestID: request, Digest: sha256.Sum256([]byte(request)), Method: "UpsertManagedRule",
		},
		PolicyID: i.Policy, Revision: rev,
		Grant: wf.Grant{
			AuthorizerID: i.User, PrincipalType: "USER", ID: idgen.NewString(),
			TenantEpoch: 1, PrincipalEpoch: 1, GrantEpoch: 1, OrgTreeVersion: 1,
			Permissions: []string{"alarm:alarmPolicy:publish", "data:property:read", "device:device:read", "product:thingModel:read"},
		},
		Draft:    catalog.Draft{Managed: catalog.Managed{PolicyID: i.Policy, Revision: rev, ModelVersion: 1}},
		Selector: catalog.Selector{ProductID: i.Product, Devices: i.devices()},
		Template: catalog.AlarmTemplate{
			Kind: "MISSING_POINT", Identifier: "temperature", Unit: "℃", Overrides: overrides,
			Base: catalog.Settings{
				RaiseAfter: new(5 * time.Second), FirstGrace: new(5 * time.Second), Lateness: new(time.Duration(0)),
			},
		},
	}
}

type releasePeers struct {
	catalog.Access
	releaseIDs
}

type releaseLease struct{}

func (releasePeers) TenantLimit(context.Context, string, string) (int64, error) { return 100, nil }

func (releaseLease) Valid() bool       { return true }
func (releaseLease) CanDispatch() bool { return true }

func (p releasePeers) Check(_ context.Context, tenant string, checks []catalog.Check) ([]wf.Grant, catalog.Lease, error) {
	grants := make([]wf.Grant, len(checks))
	for n := range checks {
		check := &checks[n]
		if tenant != p.Tenant || check.Grant.AuthorizerID != p.User || check.Grant.GrantEpoch != 1 {
			return nil, nil, catalog.ErrDenied
		}
		grants[n] = check.Grant
	}
	return grants, releaseLease{}, nil
}

func (p releasePeers) Model(_ context.Context, tenant, product string, revision int64) (catalog.Model, error) {
	if tenant != p.Tenant || product != p.Product || revision < 0 || revision > 1 {
		return catalog.Model{}, catalog.ErrIncomplete
	}
	return catalog.Model{
		ProductID: p.Product, Revision: 1, Version: 1,
		Fields:     map[string]re.Field{"temperature": {Type: re.Double, Unit: "℃"}},
		Signatures: map[string]string{"property/temperature": "double-celsius"},
	}, nil
}

func (p releasePeers) Changes(_ context.Context, m catalog.Mark) (catalog.Changes, error) {
	if m.TenantID != p.Tenant || m.ScopeSeq > 1 {
		return catalog.Changes{}, catalog.ErrIncomplete
	}
	delta := catalog.Changes{Full: !m.Ready, Through: 1}
	if delta.Full {
		for _, id := range p.devices() {
			delta.Rows = append(delta.Rows, catalog.Mutation{
				Key: catalog.Key{Kind: "DEVICE", ID: id, Parent: id}, Seq: 1,
				Data: catalog.Metadata{ProductID: p.Product, Revision: 1},
			})
		}
	}
	return delta, nil
}

func (p releasePeers) Verify(_ context.Context, tenant string, ids, groups []string) (catalog.Proof, error) {
	proof := catalog.Proof{Seq: 1, Active: map[string]catalog.Metadata{}}
	for _, id := range ids {
		if tenant != p.Tenant || len(groups) > 0 || !slices.Contains(p.devices(), id) {
			return catalog.Proof{}, catalog.ErrIncomplete
		}
		proof.Active[id] = catalog.Metadata{ProductID: p.Product, Revision: 1}
	}
	return proof, nil
}

// 只隔离尚未补代的副本；Mark、Guard 等读写始终由正式仓储裁决。
type releaseReader struct {
	*Store
	interrupted atomic.Bool
}

var errReleaseInterrupted = errors.New("测试副本的目录快照暂不可读")

func (s *releaseReader) Snapshot(ctx context.Context, tenant string) (catalog.Snapshot, error) {
	if s.interrupted.Load() {
		return catalog.Snapshot{}, errReleaseInterrupted
	}
	return s.Store.Snapshot(ctx, tenant)
}

type releaseReplica struct {
	releaseIDs
	name    string
	reader  *releaseReader
	cat     *catalog.Catalog
	clock   *clock.Fake
	runtime *wf.Engine
	storage *wd.Store
}

func openReplica(t *testing.T, pool *db.DB, ids releaseIDs, at time.Time) *releaseReplica {
	t.Helper()
	clk := clock.NewFake(at)
	store := &Store{DB: pool, Clock: clk}
	r := &releaseReplica{releaseIDs: ids, name: idgen.NewString(), clock: clk, reader: &releaseReader{Store: store}}
	r.cat = catalog.New(r.reader, releasePeers{releaseIDs: ids}, clk, r.name, nil)
	r.cat.SetRollout(r.includes, nil)
	writer := outbox.NewWriter(outbox.WriterOptions{Service: "rule", Clock: clk})
	var err error
	store.Records, err = audit.NewRecorder("rule", writer, audit.WithClock(clk))
	require.NoError(t, err)
	r.storage = wd.NewStore(wd.Options{
		DB: pool, Clock: clk, Writer: writer, Audit: store.Records, ReplayPolicy: 1, WorkGuard: r.cat.WorkGuard,
	})
	r.runtime = wf.New(wf.Dependencies{
		Internal: r.includes, Store: r.storage, Clock: clk, Catalog: r.cat,
	})
	r.cat.Attach(r.runtime)
	return r
}

func (r *releaseReplica) includes(tenant string) bool { return tenant == r.Tenant }

func (r *releaseReplica) jobs(t *testing.T, after lro.AfterTerminal) {
	t.Helper()
	var err error
	r.reader.Jobs, err = lro.NewStore("rule_task", r.storage.Writer, lro.StoreOptions{
		Service: "rule", Clock: r.clock, OnTerminal: r.reader.PublishTerminal, AfterTerminal: after,
	})
	require.NoError(t, err)
}

// 首个副本还承担受理、容量预检和执行，第二个副本只使用独立的应用池。
func openSurvivor(t *testing.T, pools *testkit.DB) *releaseReplica {
	t.Helper()
	at := clock.Real().Now().UTC().Truncate(time.Millisecond).Add(-15 * time.Minute)
	r := openReplica(t, pools.App, newReleaseIDs(), at)
	r.jobs(t, nil)
	ring, err := crypto.NewKeyring(1, map[uint32][]byte{1: crypto.GenerateKey()})
	require.NoError(t, err)
	keys, err := dekstore.New("rule", pools.DEK, nil, r.clock, idgen.V7{})
	require.NoError(t, err)
	r.storage.Env, err = crypto.NewEnvelope(crypto.NewLocalKMS(ring), keys, r.clock, crypto.DefaultEnvelopeConfig())
	require.NoError(t, err)
	sources, err := tenantlist.New(pools.App, pools.Platform, r.reader.Records, r.name)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		require.NoError(t, sources.Close(ctx))
	})
	r.storage.ArchiveTenants = &sources.Archive
	return r
}

func (r *releaseReplica) advance(t *testing.T, at time.Time) {
	t.Helper()
	d := at.Sub(r.clock.Now())
	require.GreaterOrEqual(t, d, time.Duration(0))
	r.clock.Advance(d)
}

func (r *releaseReplica) selectAt(ctx context.Context, device string, at time.Time) (wf.Binding, error) {
	b, err := r.cat.Select(ctx, wf.Selection{
		TenantID: r.Tenant, DeviceID: device, ProductID: r.Product, ObjectID: device, ObjectType: "DEVICE",
		Kind: re.Property, Keys: []string{"temperature"}, ModelVersion: 1, At: at,
	})
	if err != nil {
		return wf.Binding{}, err
	}
	if len(b) != 1 {
		return wf.Binding{}, catalog.ErrIncomplete
	}
	return b[0], nil
}
