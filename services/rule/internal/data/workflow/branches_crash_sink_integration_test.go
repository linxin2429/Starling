//go:build integration

package workflow

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"
	"uuid"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
	"github.com/linxin2429/Starling/services/rule/internal/data/sink"
)

// 出站控制面和交付状态机都使用真实 PG。只在消息确认、外部身份校验和接收端使用本地替身。
type branchSinks struct {
	store        *sink.Store
	work         sink.Work
	actor        biz.Actor
	bucket, hook *biz.Target
	seq          int64
	wire         []byte
}

func (z *branchSinks) Ensure(context.Context, string) error { return nil }
func (z *branchSinks) References(context.Context, string, string, string, int64) (int64, error) {
	return 0, nil
}

func (z *branchSinks) Check(_ context.Context, a biz.Actor, _ sink.Epochs) (sink.Epochs, func() bool, error) {
	if a.User != z.actor.User || a.Tenant != z.actor.Tenant {
		return sink.Epochs{}, nil, biz.ErrDenied
	}
	return sink.Epochs{TenantEpoch: 1, PrincipalEpoch: 1, GrantEpoch: 1}, func() bool { return true }, nil
}

func (z *branchSinks) PublishMsg(_ context.Context, m *nats.Msg) (mq.PubAck, error) {
	z.seq++
	z.wire = m.Data
	return mq.PubAck{Stream: "SINK_north", Sequence: uint64(z.seq)}, nil
}

func newBranchSinks(t *testing.T, x *rig, worker *db.DB) *branchSinks {
	t.Helper()
	z := &branchSinks{actor: biz.Actor{Tenant: x.tenant, User: x.cat.b.Grant.AuthorizerID, All: true}}
	bucket := biz.Destination{
		Protocol: biz.S3, Host: "archive.example.org", Port: biz.PortFor(biz.S3), VerificationID: "local",
		Bucket: "objects", Prefix: "freezer", Region: "test-1", ProbeKey: "freezer/probe",
		DedupMode: biz.Conditional, DedupRetention: biz.EvidenceWindow,
	}
	hook := biz.Destination{
		Protocol: biz.Webhook, Host: "forward.example.org", Port: biz.PortFor(biz.Webhook),
		VerificationID: "local", Path: "/original",
	}
	route := biz.Route{
		Group: "north", Revision: 1, PolicyRevision: 1,
		StreamCreatedNS: x.db.now().Add(-time.Hour).UnixNano(), Slots: 16,
	}
	for _, d := range []*biz.Destination{&bucket, &hook} {
		d.SchemaRevision = 1
		d.Projection = []biz.Projection{{SourcePath: "reading", OutputName: "temperature", ScalarType: "DOUBLE"}}
		d.Normalize()
		endpoint := biz.Endpoint{
			Host: d.Host, Port: d.Port, Protocol: d.Protocol, Verified: true, VerificationID: d.VerificationID,
			CIDRs: []string{"203.0.113.0/24"}, Resources: []string{d.Resource()},
			DedupMode: d.DedupMode, DedupRetention: d.DedupRetention,
		}
		if d.Protocol == biz.Webhook {
			endpoint.Resources = append(endpoint.Resources, "/changed")
		}
		route.Endpoints = append(route.Endpoints, endpoint)
	}
	z.work = sink.Work{
		DB: worker, Registry: biz.Registry{x.tenant: route}, Clock: x.clk,
		External: func(id string) bool { return id == x.tenant },
	}
	z.store = &sink.Store{
		Work: z.work, Catalog: z, Grants: z, Authority: x.engine, Publisher: z, Env: x.db.Env, Audit: x.db.Audit,
		StreamBirth: func(context.Context, string) (int64, error) { return route.StreamCreatedNS, nil },
	}
	z.store.DB = x.db.DB
	x.engine.SetSink(z.store)
	z.provision(t, &z.bucket, &bucket)
	z.provision(t, &z.hook, &hook)
	return z
}

func (z *branchSinks) change(t *testing.T, target **biz.Target, c biz.Change) biz.Mutation {
	t.Helper()
	if *target != nil {
		c.Expected, c.TargetID = (*target).Revision, (*target).ID
	}
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{
		ID: z.actor.User, TenantID: z.actor.Tenant, Type: principal.TypeUser, DataScope: principal.ScopeAll,
	})
	result, err := z.store.Change(ctx, z.actor, c)
	require.NoError(t, err, c.Operation)
	if result.Target != nil {
		*target = result.Target
	}
	return result
}

func (z *branchSinks) provision(t *testing.T, target **biz.Target, config *biz.Destination) {
	t.Helper()
	z.change(t, target, biz.Change{
		Operation: biz.Create, Config: config, DisplayName: new(config.Protocol),
		RequestID: uuid.NewV4().String(), RequestDigest: sha256.Sum256([]byte(config.Protocol)),
	})
	z.activate(t, target, 1)
	z.change(t, target, biz.Change{Operation: biz.Enable})
}

func (z *branchSinks) activate(t *testing.T, target **biz.Target, version int64) {
	t.Helper()
	ctx := t.Context()
	rev := (*target).DraftRevision
	if version > 1 {
		rev = (*target).ActiveRevision
	}
	cred := &biz.Credential{SigningKey: branchSecret(t)}
	defer cred.Clear()
	if (*target).Visible().Protocol == biz.S3 {
		cred.Scheme, cred.Login, cred.Secret = "access_key", "archive", []byte(uid())
	}
	z.change(t, target, biz.Change{Operation: biz.Stage, Revision: rev, Credential: cred})
	test := z.change(t, target, biz.Change{Operation: biz.Test, Revision: rev, CredentialVersion: version}).Test
	l, m := z.probe(t)
	require.Equal(t, test.ID, l.WorkID)
	require.Empty(t, m.Payload)
	m.Clear()
	require.NoError(t, z.work.Settle(ctx, l, biz.Result(biz.Confirmed, "OK", nil)))
	if version == 1 {
		diff, err := z.store.Preview(ctx, z.actor, (*target).ID, rev)
		require.NoError(t, err)
		z.change(t, target, biz.Change{Operation: biz.Publish, Revision: rev, DiffDigest: diff.Digest[:]})
	}
	z.change(t, target, biz.Change{Operation: biz.Activate, Revision: rev, CredentialVersion: version})
	require.Equal(t, version, (*target).ActiveCredential)
}

func (z *branchSinks) probe(t *testing.T) (biz.Lease, *biz.Material) {
	t.Helper()
	ctx := t.Context()
	lease, ok, err := z.work.Claim(ctx, z.actor.Tenant, true)
	require.NoError(t, err)
	require.True(t, ok)
	m, err := z.Permit(ctx, lease)
	require.NoError(t, err)
	require.NoError(t, z.work.Start(ctx, lease, m.PermitUntil))
	return lease, m
}

func (z *branchSinks) Permit(ctx context.Context, lease biz.Lease) (*biz.Material, error) {
	actor := principal.WithPrincipal(ctx, &principal.Principal{Type: principal.TypeService, ID: "rule-sink-north"})
	return z.store.Issue(actor, biz.Ticket{
		Tenant: lease.TenantID, Group: lease.Group, WorkID: lease.WorkID, AttemptID: lease.AttemptID,
		Generation: lease.Generation, RequestID: lease.RequestID, Probe: lease.Purpose == biz.ProbeOnly,
	})
}

func (z *branchSinks) accept(t *testing.T, b *branchRun) {
	t.Helper()
	ctx := t.Context()
	for range 2 {
		_, state, err := z.store.PublishOne(ctx, b.tenant, "")
		require.NoError(t, err)
		require.Equal(t, "ok", state)
		m := new(eventv1.SinkDelivery)
		require.NoError(t, proto.Unmarshal(z.wire, m))
		require.Equal(t, b.run.MID, m.GetInputMid())
		require.Equal(t, b.executionID, m.GetExecutionId())
		ref := biz.Pointer{
			Tenant: b.tenant, Group: "north", Action: m.GetActionId(), Target: m.GetTargetId(),
			Route: m.GetRouteRevision(), Revision: m.GetTargetRevision(), Dispatch: m.GetDispatchId(),
			Digest: sha256.Sum256(z.wire), Sequence: z.seq,
		}
		require.NoError(t, z.work.Accept(ctx, ref))
		require.NoError(t, z.work.Accept(ctx, ref))
	}
}

func (z *branchSinks) deliver(t *testing.T, b *branchRun) {
	t.Helper()
	ctx := t.Context()
	// 在真实接管与首次写出之间轮换密钥、修订草稿。旧动作仍应投递原路径及字段。
	z.activate(t, &z.hook, 2)
	changed := *z.hook.Published
	changed.Path = "/changed"
	changed.Projection = []biz.Projection{{SourcePath: "private", OutputName: "extra", ScalarType: "DOUBLE"}}
	z.change(t, &z.hook, biz.Change{Operation: biz.Edit, Config: &changed})
	require.Greater(t, z.hook.DraftRevision, z.hook.ActiveRevision)
	b.clk.Advance(100 * time.Millisecond)
	w := biz.Worker{
		Store: &z.work, Permits: z, Adapter: b.receiver, Registry: z.store.Registry, Clock: b.clk, External: z.work.External,
	}
	for range 2 {
		claimed, err := w.Step(ctx, b.tenant, false)
		require.NoError(t, err)
		require.True(t, claimed)
	}
}

// Do 在真实发送许可签发后产生一个本地实收。HTTP 已写入收件账本，但不返回成功证据。
func (r *branchReceiver) Do(ctx context.Context, m *biz.Material, start func(context.Context) error) biz.Outcome {
	t, b := r.t, r.b
	require.NoError(t, start(ctx))
	require.Equal(t, int64(1), m.Revision)
	require.Contains(t, string(m.Payload), "31.25")
	require.NotContains(t, string(m.Payload), "extra")
	require.Equal(t, m.Digest, sha256.Sum256(m.Payload))
	result := biz.Result(biz.Confirmed, "OK", m.Payload)
	switch m.Config.Protocol {
	case biz.S3:
		require.Equal(t, b.config.Bucket, m.TargetID)
		require.Equal(t, b.original["archive"].View.ID, m.ActionID)
		b.receiver.record(t, "object", m.ActionID, m.Digest)
		r.object = append([]byte(nil), m.Payload...)
	case biz.Webhook:
		require.Equal(t, b.config.Hook, m.TargetID)
		require.Equal(t, b.original["forward"].View.ID, m.ActionID)
		require.Equal(t, "/original", m.Config.Path)
		require.Equal(t, int64(2), m.CredentialVersion)
		require.False(t, m.Config.Queryable())
		b.receiver.record(t, "http", m.ActionID, m.Digest)
		r.http = append([]byte(nil), m.Payload...)
		result = biz.Result(biz.Ambiguous, "RESPONSE_LOST", nil)
	default:
		t.Fatal("意外协议")
	}
	return result
}
