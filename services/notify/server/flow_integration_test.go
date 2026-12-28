//go:build integration

package server

import (
	"context"
	"crypto/rand"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/dekstore"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
	"github.com/linxin2429/Starling/services/notify/internal/data"
	"github.com/linxin2429/Starling/services/notify/internal/data/migrations"
	"github.com/linxin2429/Starling/services/notify/internal/observe"
	"github.com/linxin2429/Starling/services/notify/internal/service"
)

const (
	inboxType     = v1.ChannelType_CHANNEL_TYPE_INBOX
	alarmCategory = v1.Category_CATEGORY_ALARM
	alarmSource   = eventv1.NotificationSource_NOTIFICATION_SOURCE_ALARM
	published     = v1.PublicationState_PUBLICATION_STATE_PUBLISHED
)

type flow struct {
	*service.API
	*service.Internal
	system                  *biz.System
	store                   *data.Store
	business, platform      *db.DB
	migrationOwner          *db.DB
	clock                   *clock.Fake
	tenant, owner, reviewer uuid.UUID
	hints                   []*biz.InboxMessage
	revoked                 bool
	trustedDigest           []byte
	deny                    string
	users                   []uuid.UUID
	revision                int64
	dispatch.Queue
	jobs          []dispatch.Job
	activationKey string
	retries       int
}

func (f *flow) Check(ctx context.Context, t uuid.UUID, grants []biz.Grant) ([]biz.Grant, error) {
	if _, ok := f.business.Tx(ctx); ok || len(grants) == 0 || t != f.tenant {
		return nil, biz.ErrIntegrity
	}
	next := slices.Clone(grants)
	for i, g := range next {
		if slices.Contains(g.Permissions, f.deny) {
			return nil, biz.ErrDenied
		}
		next[i].TenantEpoch = 1
		next[i].GrantEpoch = 1
		next[i].PrincipalEpoch = 1
		next[i].PermissionVersion = 1
		next[i].OrgTreeVersion = 1
		next[i].UserVersion = 1
		next[i].Scope = principal.ScopeAll
		if g.Purpose == "SELF_ADDRESS_VERIFY" {
			next[i].Scope = principal.ScopeSelf
		}
	}
	return next, nil
}

func (f *flow) Recipients(ctx context.Context, t uuid.UUID, sel []biz.Selector,
	field string, only []uuid.UUID,
) ([]biz.Recipient, error) {
	if _, ok := f.business.Tx(ctx); ok || t != f.tenant {
		return nil, biz.ErrIntegrity
	}
	var out []biz.Recipient
	for _, user := range f.users {
		if len(only) > 0 && !slices.Contains(only, user) {
			continue
		}
		r := biz.Recipient{UserID: user, Revision: f.revision, Available: true}
		var idx int32
		for _, s := range sel {
			if s.Kind != biz.User || s.ID == user {
				r.Selectors = append(r.Selectors, idx)
			}
			idx++
		}
		if len(r.Selectors) == 0 {
			continue
		}
		if field == "EMAIL" {
			r.Address = "person@example.test"
		}
		if field == "PHONE" {
			r.Address = "+8613812345678"
		}
		out = append(out, r)
	}
	return out, nil
}

func (f *flow) OnCall(context.Context, uuid.UUID, uuid.UUID, time.Time) ([]uuid.UUID, int64, error) {
	return f.users, 1, nil
}

func (f *flow) Source(ctx context.Context, t uuid.UUID, in *biz.Intent) (biz.Evidence, error) {
	if _, ok := f.business.Tx(ctx); ok || t != f.tenant || len(in.Digest) != 32 {
		return biz.Evidence{}, biz.ErrIntegrity
	}
	if len(f.trustedDigest) != 0 && !slices.Equal(in.Digest, f.trustedDigest) {
		return biz.Evidence{}, biz.ErrNotFound
	}
	event := "TRIGGER"
	if in.Source == biz.SourceRule {
		event = "RULE"
	}
	return biz.Evidence{
		Authorized: !f.revoked, Until: f.clock.Now().Add(time.Second), OriginalMID: in.MID.String(),
		Origin: biz.Origin{EventType: event, MergeScope: in.Route.ID.String()},
	}, nil
}

func (f *flow) Inbox(ctx context.Context, t uuid.UUID, m *biz.InboxMessage) error {
	if _, ok := f.business.Tx(ctx); ok || t != f.tenant {
		return biz.ErrIntegrity
	}
	f.hints = append(f.hints, m)
	return nil
}

func (f *flow) Enqueue(ctx context.Context, j dispatch.Job) error {
	if _, ok := f.business.Tx(ctx); !ok {
		return biz.ErrIntegrity
	}
	f.jobs = append(f.jobs, j)
	if j.Operation == dispatch.Probe {
		return f.system.Settle(ctx, dispatch.Update{Ref: j.Ref, State: "CONNECTED"})
	}
	return nil
}

func user(ctx context.Context, tenant, owner uuid.UUID) context.Context {
	return principal.WithPrincipal(ctx, &principal.Principal{
		Type: principal.TypeUser, ID: owner.String(), TenantID: tenant.String(),
		DataScope: principal.ScopeAll, PermVersion: 1, IssuedBy: "apigw",
	})
}

func internal(ctx context.Context, who string) context.Context {
	return principal.WithPrincipal(ctx, &principal.Principal{Type: principal.TypeService, ID: who, IssuedBy: who})
}

func setupFlow(t *testing.T, p *testutil.Postgres) *flow {
	t.Helper()
	c := clock.NewFake(time.Date(2026, 12, 31, 23, 59, 55, 0, time.UTC))
	d := p.NewDatabase(t)
	roles := migrations.Roles{App: d.AppRole(), Platform: d.PlatformRole()}
	ms, err := migrations.GoMigrations(roles)
	requireOK(t, err)
	cfg := db.DefaultMigrateConfig("notify")
	cfg.DSN, cfg.Password = d.MigratorDSN, d.Password
	migrator, err := db.OpenMigrator(cfg, migrations.FS, db.WithGoMigrations(ms...), db.WithOutput(io.Discard))
	requireOK(t, err)
	require.NoError(t, migrator.Run(t.Context(), []string{db.MigrateUp}))
	require.NoError(t, migrator.Close())
	pool := func(dsn string, platform bool) *db.DB {
		cfg := db.DefaultConfig("notify")
		cfg.DSN, cfg.Password, cfg.AllowPlatform = dsn, d.Password, platform
		cfg.TxMaxRetries = 0
		dbp, err := db.Open(t.Context(), cfg, db.WithClock(c))
		requireOK(t, err)
		t.Cleanup(dbp.Close)
		return dbp
	}
	owner := pool(d.MigratorDSN, false)
	pm, err := db.NewPartman(owner, migrations.PartitionSpecs(owner, roles), db.WithPartmanClock(c))
	requireOK(t, err)
	_, err = pm.Maintain(t.Context())
	requireOK(t, err)
	f := &flow{
		business: pool(d.AppDSN, false), platform: pool(d.PlatformDSN, true), migrationOwner: owner,
		tenant: idgen.New(), owner: idgen.New(), reviewer: idgen.New(), clock: c, revision: 1,
	}
	f.users = []uuid.UUID{f.owner, f.reviewer}
	ring, err := crypto.NewKeyring(1, map[uint32][]byte{1: []byte(rand.Text() + rand.Text())[:32]})
	requireOK(t, err)
	ks, err := dekstore.New("notify", pool(d.AppDSN, false), nil, c, idgen.V7{})
	requireOK(t, err)
	env, err := crypto.NewEnvelope(crypto.NewLocalKMS(ring), ks, c, crypto.DefaultEnvelopeConfig())
	requireOK(t, err)
	f.store, err = data.New(f.business, f.platform, env, c, idgen.V7{}, "control-test")
	requireOK(t, err)
	m := observe.New(prometheus.NewRegistry())
	f.store.SetMetrics(m)
	gate, err := (rollout.Config{Internal: f.tenant.String(), External: f.tenant.String()}).Compile("test")
	requireOK(t, err)
	f.activationKey = rand.Text() + rand.Text()
	key, err := f.store.LoadPrivacyKey(t.Context(), f.activationKey, "")
	requireOK(t, err)
	f.system = biz.New(f.store, f, c, idgen.V7{}, key, f, m, 1, gate)
	f.system.SetQueue(f)
	f.API, err = service.New(f.system, c, rand.Text()+rand.Text(), "")
	requireOK(t, err)
	f.Internal = service.NewInternal(f.system, nil)
	return f
}

func TestNotificationFlow(t *testing.T) {
	pg, err := testutil.StartPostgres(t.Context())
	requireOK(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	t.Run("定时公告前滚迁移", func(t *testing.T) { announcementUpgrade(t, pg) })
	for _, tc := range []struct {
		name string
		run  func(*testing.T, *flow)
	}{
		{"审批至入箱", inboxFlow},
		{"规则原意图", ruleIntentFlow},
		{"安全告警权限", securityFlow},
		{"入箱锁与许可", inboxDeadlineFlow},
		{"收件依据批量读取", bulkRecipientsFlow},
		{"值班快照与交集", onCallFlow},
		{"依赖恢复唤醒", dependencyFlow},
		{"持有证明与拒收", verificationFlow},
		{"指纹更新与跨月限额", privacyFlow},
		{"租户隔离与并发接管", ledgerFlow},
		{"活跃租户交替领取", fairnessFlow},
		{"平台轮次审计", platformScanFlow},
		{"派发轮次审计", dispatchScanFlow},
		{"审计不可用禁止扫描", missingScanAuditFlow},
		{"巡检完成后补记审计", orphanScanRetryFlow},
		{"目录修改、驳回和删除", catalogFlow},
		{"失败补偿与尝试凭据", retryFlow},
		{"联系人与外发", contactFlow},
		{"静态路由和凭据轮换", rotationFlow},
		{"共享公告与个人选择", announcementFlow},
		{"定时公告按到点人群生效", announcementScheduleFlow},
		{"定时公告关闭与过期", announcementClosedFlow},
		{"定时公告旧预约恢复", announcementRestoreFlow},
		{"定时公告许可失效回滚", announcementLeaseFlow},
		{"测试和管理", channelFlow},
		{"合并与冲突", mergeFlow},
		{"停用与拒绝", withdrawFlow},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.run(t, setupFlow(t, pg)) })
	}
}

func (f *flow) channel(t *testing.T) *v1.Channel {
	t.Helper()
	ctx := user(t.Context(), f.tenant, f.owner)
	req := &v1.CreateChannelRequest{Channel: &v1.Channel{
		DisplayName: "本人站内信",
		ChannelType: inboxType,
	}, RequestId: uuid.NewString()}
	ch, err := f.CreateChannel(ctx, req)
	requireOK(t, err)
	again, err := f.CreateChannel(ctx, req)
	requireOK(t, err)
	require.True(t, proto.Equal(again, ch))
	req.Channel.DisplayName = "修改请求参数"
	_, err = f.CreateChannel(ctx, req)
	require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	ch, err = f.SubmitChannel(ctx, &v1.SubmitChannelRequest{Name: ch.GetName(), Etag: ch.GetEtag()})
	requireOK(t, err)
	ch, err = f.PublishChannel(ctx, &v1.PublishChannelRequest{
		Name: ch.GetName(),
		Etag: ch.GetEtag(), CandidateDigest: ch.GetCandidateDigest(),
	})
	requireOK(t, err)
	require.Equal(t, published, ch.GetState())
	require.True(t, ch.GetDeliveryCapable())
	return ch
}

func variables(count, severity int64) []*eventv1.NotificationVariable {
	return []*eventv1.NotificationVariable{
		{Key: "count", Value: &eventv1.NotificationVariable_IntegerValue{IntegerValue: count}},
		{Key: "severity", Value: &eventv1.NotificationVariable_IntegerValue{IntegerValue: severity}},
	}
}

func (f *flow) template(t *testing.T) *v1.Template {
	t.Helper()
	return f.templateFor(t, alarmCategory)
}

func (f *flow) templateFor(t *testing.T, category v1.Category) *v1.Template {
	t.Helper()
	ctx := user(t.Context(), f.tenant, f.owner)
	v := &v1.Template{
		DisplayName: "等级模板", Category: category, DefaultLocale: "zh-CN",
		Variables: []*v1.Variable{
			{
				Key: "count", Type: v1.VariableType_VARIABLE_TYPE_INTEGER, Required: true,
				Minimum: 1, Maximum: 1000,
			},
			{
				Key: "severity", Type: v1.VariableType_VARIABLE_TYPE_INTEGER, Required: true,
				Minimum: 1, Maximum: 5,
			},
		},
		Localizations: []*v1.Localization{
			{Locale: "zh-CN", Inbox: &v1.TextVariant{
				Title: "冷柜告警",
				Body:  "等级 {{severity}}，共 {{count}} 件", Summary: "共 {{member_count}} 条",
			}},
			{Locale: "en", Inbox: &v1.TextVariant{
				Title: "Freezer alert",
				Body:  "Severity {{severity}}, {{count}} incidents", Summary: "{{member_count}} events",
			}},
		},
	}
	tpl, err := f.CreateTemplate(ctx, &v1.CreateTemplateRequest{Template: v})
	requireOK(t, err)
	preview, err := f.PreviewTemplate(ctx, &v1.PreviewTemplateRequest{
		Name: tpl.GetName(), ChannelType: inboxType, Locale: "en-GB", MemberCount: 1,
		Variables: variables(2, 3),
	})
	requireOK(t, err)
	require.Equal(t, "Severity 3, 2 incidents", preview.GetBody())
	tpl, err = f.SubmitTemplate(ctx, &v1.SubmitTemplateRequest{Name: tpl.GetName(), Etag: tpl.GetEtag()})
	requireOK(t, err)
	tpl, err = f.PublishTemplate(ctx, &v1.PublishTemplateRequest{
		Name: tpl.GetName(),
		Etag: tpl.GetEtag(), CandidateDigest: tpl.GetCandidateDigest(),
	})
	requireOK(t, err)
	return tpl
}

func byUser(u uuid.UUID) *v1.Selector {
	return &v1.Selector{Target: &v1.Selector_UserId{UserId: u.String()}}
}

func (f *flow) route(t *testing.T, ch *v1.Channel, tpl *v1.Template) *v1.NotificationRoute {
	t.Helper()
	return f.routeTo(t, ch, tpl, byUser(f.owner))
}

func (f *flow) routeTo(t *testing.T, ch *v1.Channel, tpl *v1.Template, sel ...*v1.Selector) *v1.NotificationRoute {
	t.Helper()
	ctx := user(t.Context(), f.tenant, f.owner)
	source := alarmSource
	if tpl.GetCategory() == v1.Category_CATEGORY_RULE {
		source = eventv1.NotificationSource_NOTIFICATION_SOURCE_RULE
	}
	v := &v1.NotificationRoute{
		DisplayName: "冷柜告警", Category: tpl.GetCategory(), DefaultLocale: "zh-CN",
		Sources: []eventv1.NotificationSource{source},
		Bindings: []*v1.Binding{{
			Channel: ch.GetName(), ChannelRevision: ch.GetRevision(), Template: tpl.GetName(),
			TemplateRevision: tpl.GetRevision(),
			Selectors:        sel,
		}},
	}
	route, err := f.CreateNotificationRoute(ctx, &v1.CreateNotificationRouteRequest{NotificationRoute: v})
	requireOK(t, err)
	route, err = f.SubmitNotificationRoute(ctx, &v1.SubmitNotificationRouteRequest{Name: route.
		GetName(), Etag: route.GetEtag()})
	requireOK(t, err)
	review := ctx
	if len(sel) > 1 {
		review = user(t.Context(), f.tenant, f.reviewer)
	}
	route, err = f.PublishNotificationRoute(review, &v1.PublishNotificationRouteRequest{
		Name: route.GetName(), Etag: route.GetEtag(), CandidateDigest: route.GetCandidateDigest(),
	})
	requireOK(t, err)
	require.Equal(t, published, route.GetState())
	return route
}

func (f *flow) request(route *v1.NotificationRoute) *eventv1.NotificationRequested {
	now := f.clock.Now()
	id := idgen.NewString()
	return &eventv1.NotificationRequested{
		Mid: idgen.NewString(), TenantId: f.tenant.String(), NotificationId: id, Source: alarmSource,
		ActionId: idgen.NewString(), BusinessKey: "alarm:" + id,
		RouteId: strings.TrimPrefix(route.GetName(), "notificationRoutes/"), RouteRevision: route.GetRevision(),
		OccurredAt: timestamppb.New(now), ExpiresAt: timestamppb.New(now.Add(time.Hour)),
		Variables: variables(1, 3),
		RootMid:   idgen.NewString(), CausationMid: idgen.NewString(), Hop: 1,
	}
}

func (f *flow) accept(t *testing.T, in *eventv1.NotificationRequested) {
	t.Helper()
	f.consume(t, in, 0)
}

func (f *flow) consume(t *testing.T, in *eventv1.NotificationRequested, replay int64) {
	t.Helper()
	wire, err := proto.MarshalOptions{Deterministic: true}.Marshal(in)
	requireOK(t, err)
	source := "alarm"
	if in.GetSource() == eventv1.NotificationSource_NOTIFICATION_SOURCE_RULE {
		source = "rule"
	}
	ev := mq.Event{
		ID: uuid.MustParse(in.GetMid()), Tenant: f.tenant, Time: in.GetOccurredAt().AsTime(),
		Subject: mq.NotifySubject(f.tenant, "request"), Type: mq.CETypeNotificationRequested, Data: wire,
	}
	original, err := mq.NewBuilder(source, f.clock, idgen.V7{}).Build(t.Context(), &ev)
	requireOK(t, err)
	if replay > 0 {
		original, err = mq.ReplayMessage(original, replay)
		requireOK(t, err)
	}
	d := &mq.Delivery{Message: mq.Message{Subject: original.Subject, Data: original.Data, Header: original.Header}}
	require.NoError(t, f.ConsumerSpecs()[0].Handler(t.Context(), d))
}

func (f *flow) drain(t *testing.T, n int) {
	t.Helper()
	tasks, err := f.system.Claim(t.Context(), 32)
	requireOK(t, err)
	require.Len(t, tasks, n)
	for i := range tasks {
		require.NoError(t, f.system.Process(t.Context(), tasks[i]))
	}
}

func inboxFlow(t *testing.T, f *flow) {
	ctx := user(t.Context(), f.tenant, f.owner)
	route := f.route(t, f.channel(t), f.template(t))
	req := f.request(route)
	snapshot, err := f.GetRoute(internal(ctx, "alarm"), &v1.GetRouteRequest{
		TenantId: f.tenant.String(), RouteId: req.GetRouteId(), RouteRevision: req.GetRouteRevision(),
	})
	requireOK(t, err)
	require.True(t, snapshot.GetEnabled())
	f.accept(t, req)
	f.accept(t, req)
	f.drain(t, 1)
	f.clock.Advance(10 * time.Second)
	f.drain(t, 1)
	require.Len(t, f.hints, 1)
	require.Empty(t, f.jobs)
	list, err := f.ListInboxMessages(ctx, &v1.ListInboxMessagesRequest{})
	requireOK(t, err)
	require.Len(t, list.GetInboxMessages(), 1)
	item := list.GetInboxMessages()[0]
	require.Equal(t, "等级 3，共 1 件", item.GetBody())
	n, err := f.GetNotification(ctx, &v1.GetNotificationRequest{Name: "notifications/" + req.GetNotificationId()})
	requireOK(t, err)
	require.Equal(t, int32(1), n.GetCounts().GetDelivered())
	readFlow(t, f, req, item)
	requireOK(t, f.system.Reconcile(t.Context()))
}

func requireOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		e := errorx.From(err)
		t.Fatalf("通知流程失败，%v，%v，%v", err, e.Metadata(), e.Cause())
	}
}
