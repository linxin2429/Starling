//go:build integration

package data

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"testing"
	"uuid"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/quota"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	sub "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
	subdata "github.com/linxin2429/Starling/services/rule/internal/data/subscription"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

type tenantLimits struct {
	catalog.Access
	tenant, key string
	err         error
}

func (a *tenantLimits) TenantLimit(ctx context.Context, tenant, key string) (int64, error) {
	if _, ok := db.TxFromContext(ctx); ok || a.tenant != tenant || a.key != key {
		return 0, errors.New("限额回源的事务、租户或配额键不正确")
	}
	return 2, a.err
}

func TestTenantLimits(t *testing.T) {
	pools := testkit.Open(t)
	r := openSurvivor(t, pools)
	t.Run("rules", func(t *testing.T) { checkRuleQuota(t, r) })
	t.Run("subscriptions", func(t *testing.T) { checkSubscriptionQuota(t, r) })
	t.Run("script", func(t *testing.T) { checkScriptQuota(t, openSurvivor(t, pools)) })
}

func checkScriptQuota(t *testing.T, r *releaseReplica) {
	ctx := t.Context()
	r.reader.Envelope = r.storage.Env
	a := &tenantLimits{
		tenant: r.Tenant, key: quota.RulesPerTenant,
		err: errorx.Unavailable(errorx.ReasonUnavailable, "IAM 暂时不可用"),
	}
	c := catalog.New(r.reader, a, r.clock, r.name, nil)
	ch := catalog.Change{
		Actor:  catalog.Actor{TenantID: r.Tenant, ID: r.User, Type: "USER", Direct: true, All: true},
		Method: "CreateRule", RequestID: uuid.NewV4().String(),
	}
	draft := catalog.Rule{Kind: "SCENE", DisplayName: "脚本草稿", Draft: catalog.Draft{
		Definition: ruleengine.Definition{
			FormatVersion: 1,
			Nodes:         []ruleengine.Node{{ID: "normalize", Transform: &ruleengine.Transform{}}},
		},
	}}
	create := func() (catalog.Rule, error) {
		return c.SaveRule(ctx, ch, draft, []catalog.Script{{NodeID: "normalize", Source: "return {}"}})
	}
	keyCount := func() int64 {
		var count int64
		require.NoError(t, r.reader.InTx(ctx, r.Tenant, func(txCtx context.Context) error {
			return r.reader.DB.Conn(txCtx).Raw(
				"SELECT count(*) FROM tenant_data_key WHERE tenant_id=?", r.Tenant).Scan(&count).Error
		}))
		return count
	}
	require.Zero(t, keyCount())
	_, err := create()
	require.ErrorIs(t, err, a.err)
	require.Zero(t, keyCount())

	a.err = nil
	saved, err := create()
	require.NoError(t, err)
	require.NotEmpty(t, saved.ID)
	require.Equal(t, int64(1), keyCount())
}

// 先用掉一个名额，再让 32 个不同请求竞争最后一个。失败请求不应留下响应或占用名额。
func lastSlot(t *testing.T, a *tenantLimits, create func(string) (string, error), remove func(string) error) {
	t.Helper()
	first, err := create(uuid.NewV4().String())
	require.NoError(t, err)
	require.NotEmpty(t, first)
	type result struct {
		request, id string
		err         error
	}
	var outcomes [32]result
	var ready, done sync.WaitGroup
	start := make(chan struct{})
	ready.Add(len(outcomes))
	for i := range outcomes {
		done.Go(func() {
			o := &outcomes[i]
			o.request = uuid.NewV4().String()
			ready.Done()
			<-start
			o.id, o.err = create(o.request)
		})
	}
	ready.Wait()
	close(start)
	done.Wait()
	var winner result
	var retry string
	for _, o := range &outcomes {
		if o.err == nil {
			require.Empty(t, winner.id)
			require.NotEmpty(t, o.id)
			require.NotEqual(t, first, o.id)
			winner = o
			continue
		}
		require.Empty(t, o.id)
		require.Equal(t, errorx.CodeResourceExhausted, errorx.CodeOf(o.err), "%v", o.err)
		require.Equal(t, errorx.ReasonQuotaExceeded, errorx.ReasonOf(o.err))
		require.Equal(t, map[string]string{"quota": a.key, "limit": "2"}, errorx.From(o.err).Metadata())
		retry = o.request
	}
	require.NotEmpty(t, winner.id)
	a.err = errorx.Unavailable(errorx.ReasonUnavailable, "冷缓存且 IAM 不可用")
	replay, err := create(winner.request)
	require.NoError(t, err)
	require.Equal(t, winner.id, replay)
	_, err = create(retry)
	require.ErrorIs(t, err, a.err)
	require.NoError(t, remove(winner.id))
	a.err = nil
	replacement, err := create(retry)
	require.NoError(t, err)
	require.NotEmpty(t, replacement)
	require.NotEqual(t, winner.id, replacement)
}

func checkRuleQuota(t *testing.T, r *releaseReplica) {
	ctx := t.Context()
	_, err := r.cat.Manage(ctx, r.policy(1))
	require.NoError(t, err)
	a := &tenantLimits{tenant: r.Tenant, key: quota.RulesPerTenant}
	c := catalog.New(r.reader, a, r.clock, r.name, nil)
	actor := catalog.Actor{TenantID: r.Tenant, ID: r.User, Type: "USER", Direct: true, All: true}
	create := func(req string) (string, error) {
		ch := catalog.Change{
			Actor: actor, Method: "CreateRule", RequestID: req, Digest: sha256.Sum256([]byte(req)),
		}
		v, err := c.SaveRule(ctx, ch, catalog.Rule{Kind: "SCENE", DisplayName: req}, nil)
		return v.ID, err
	}
	lastSlot(t, a, create, func(id string) error {
		return c.DeleteRule(ctx, catalog.Change{Actor: actor, Method: "DeleteRule", Expected: 1}, id)
	})
	_, err = create(uuid.NewV4().String())
	require.Equal(t, errorx.ReasonQuotaExceeded, errorx.ReasonOf(err))
}

func checkSubscriptionQuota(t *testing.T, r *releaseReplica) {
	ctx := t.Context()
	a := &tenantLimits{tenant: r.Tenant, key: quota.SubscriptionsPerTenant}
	gate := sub.Gate{Internal: r.includes}
	store := &subdata.Store{
		DB: r.reader.DB, Clock: r.clock, Audit: r.reader.Records, Catalog: r.cat, Epoch: "quota-it",
		TenantLimit: a.TenantLimit, Gate: gate,
	}
	s := sub.New(store, nil, nil, nil, r.clock, nil, gate)
	actor := sub.Actor{Tenant: r.Tenant, ID: r.User}
	create := func(req string) (string, error) {
		cmd := sub.Command{
			Query: sub.Query{Key: sub.Key{Tenant: r.Tenant}, Method: "create_subscription"},
			Actor: actor, RequestID: req, Fingerprint: sha256.Sum256([]byte(req)),
		}
		out, err := s.Manage(ctx, cmd, sub.Edit{Sub: sub.Subscription{
			DisplayName: req, Sources: []sub.Source{{Kind: "PROPERTY", Product: r.Product}},
			Fields: []sub.Field{{SourcePath: "dp.temp", OutputName: "temperature", Type: "DOUBLE"}},
		}})
		return out.Sub.ID, err
	}
	lastSlot(t, a, create, func(id string) error {
		_, err := s.Manage(ctx, sub.Command{
			Query: sub.Query{Key: sub.Key{Tenant: r.Tenant, Subscription: id}, Method: "delete_subscription"},
			Actor: actor, Revision: 1,
		}, sub.Edit{})
		return err
	})
	page, err := s.List(ctx, actor, sub.ListQuery{Key: sub.Key{Tenant: r.Tenant}, Kind: "subscriptions", Limit: 5})
	require.NoError(t, err)
	require.Len(t, page.Subscriptions, 2)
}
