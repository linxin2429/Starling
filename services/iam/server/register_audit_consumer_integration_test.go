//go:build integration

package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/common/v1"
	eventv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/event/v1"
	"github.com/dengxinlin/iot-platform/pkg/audit"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/db"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/pkg/mq"
	pkgtestutil "github.com/dengxinlin/iot-platform/pkg/testutil"
	"github.com/dengxinlin/iot-platform/services/iam/conf"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
	"github.com/dengxinlin/iot-platform/services/iam/internal/testutil"
)

// auditITWait 是等待消费结果的上限。
const auditITWait = 30 * time.Second

// auditITEnv 是审计消费者的装配测试环境：iam 连接本测试独占的 NATS（AUDIT 是 WorkQueue，共享 NATS 上所有实例共用
// durable iam-audit，会互相消费对方的消息）。
type auditITEnv struct {
	*testEnv
	js jetstream.JetStream
}

// startAuditServer 启动独占的 NATS（建好 DOMAIN / AUDIT / DLQ stream）与连接它的 iam。
func startAuditServer(t *testing.T) *auditITEnv {
	t.Helper()
	ctx := t.Context()
	nc, err := tcnats.Run(ctx, pkgtestutil.NATSImage, testcontainers.WithCmd("-js"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(nc) })
	url, err := nc.ConnectionString(ctx)
	require.NoError(t, err)
	conn, err := nats.Connect(url)
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	require.NoError(t, err)
	require.NoError(t, mq.EnsureStreams(ctx, js, mq.DomainStream(mq.StreamOptions{}), mq.AuditStream(mq.StreamOptions{}),
		mq.DLQStream(mq.StreamOptions{})))
	e := startServerWith(t, func(c *conf.Config) { c.NATS.Servers = []string{url} })
	return &auditITEnv{testEnv: e, js: js}
}

// auditITRecord 返回租户 tenant 中发生在 occur 的一条用户操作审计（操作者租户 actorTenant）。
func auditITRecord(t *testing.T, tenant, actorTenant uuid.UUID, occur time.Time) *eventv1.AuditRecord {
	t.Helper()
	occur = occur.UTC().Truncate(time.Millisecond)
	nv, err := structpb.NewStruct(map[string]any{"display_name": "Bob"})
	require.NoError(t, err)
	rec := &eventv1.AuditRecord{
		Id: idgen.NewV7At(occur).String(), Source: "iam", TenantId: tenant.String(),
		Actor:  &eventv1.Actor{Type: commonv1.PrincipalType_PRINCIPAL_TYPE_USER, Id: idgen.NewString(), DisplayName: "Ops"},
		Action: "updated", ResourceType: "iam.iot/User", ResourceName: "users/" + idgen.NewString(), NewValue: nv,
		ChangedFields: []string{"display_name"}, Result: eventv1.AuditRecord_RESULT_SUCCEEDED, ClientIp: "192.0.2.1",
		OccurTime: timestamppb.New(occur),
	}
	if actorTenant != uuid.Nil {
		rec.ActorTenantId = actorTenant.String()
	}
	return rec
}

// publish 按发布侧的约定（主题、CloudEvents 头、每次投递唯一的 Nats-Msg-Id）把记录发到 AUDIT 流；mutate 可改写主题与消息头。
// 返回实际发送的 ce-id。
func (e *auditITEnv) publish(t *testing.T, rec *eventv1.AuditRecord, mutate func(subject *string, h nats.Header),
) string {
	t.Helper()
	b, err := proto.Marshal(rec)
	require.NoError(t, err)
	subject := mq.AuditSubject(rec.GetSource(), "user", rec.GetAction())
	h := nats.Header{}
	h.Set(mq.HeaderSpecVersion, mq.SpecVersion)
	h.Set(mq.HeaderID, rec.GetId())
	h.Set(mq.HeaderType, audit.CEType)
	h.Set(mq.HeaderSource, "/iot/"+rec.GetSource())
	h.Set(mq.HeaderTime, rec.GetOccurTime().AsTime().Format(time.RFC3339Nano))
	h.Set(mq.HeaderTenant, rec.GetTenantId())
	h.Set(mq.HeaderContentType, mq.ContentTypeProto)
	// 重复投递模拟为 DLQ 重放或去重窗口之后的重发：Nats-Msg-Id 不同，JetStream 不去重。
	h.Set(mq.HeaderMsgID, idgen.NewString())
	if mutate != nil {
		mutate(&subject, h)
	}
	_, err = e.js.PublishMsg(t.Context(), &nats.Msg{Subject: subject, Header: h, Data: b})
	require.NoError(t, err)
	return h.Get(mq.HeaderID)
}

// rows 返回租户 tenant 中 ID 为 id 的审计行数（RLS 内查询）。
func (e *auditITEnv) rows(t *testing.T, tenant uuid.UUID, id string) int {
	t.Helper()
	var n int
	require.NoError(t, e.db.App.InTx(db.WithTenant(t.Context(), tenant.String()), func(ctx context.Context) error {
		return e.db.App.Conn(ctx).Raw("SELECT count(*) FROM audit_log WHERE tenant_id = ? AND id = ?", tenant, id).
			Row().Scan(&n)
	}))
	return n
}

// counter 返回 iam 注册表中计数器 name 在 labels 下的值（不存在为 0）。
func (e *auditITEnv) counter(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()
	families, err := e.handle.app.Metrics().Gather()
	require.NoError(t, err)
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
	next:
		for _, m := range f.GetMetric() {
			got := map[string]string{}
			for _, l := range m.GetLabel() {
				got[l.GetName()] = l.GetValue()
			}
			for k, v := range labels {
				if got[k] != v {
					continue next
				}
			}
			return m.GetCounter().GetValue()
		}
	}
	return 0
}

// records 返回 iot_iam_audit_records_total{result}。
func (e *auditITEnv) records(t *testing.T, result string) float64 {
	t.Helper()
	return e.counter(t, "iot_iam_audit_records_total", map[string]string{"result": result})
}

// dlq 返回 dlq.iam.iam-audit 中各消息的 ce-id → Iot-Dlq-Reason。
func (e *auditITEnv) dlq(t *testing.T) map[string]string {
	t.Helper()
	ctx := t.Context()
	s, err := e.js.Stream(ctx, mq.StreamDLQ)
	require.NoError(t, err)
	info, err := s.Info(ctx)
	require.NoError(t, err)
	out := map[string]string{}
	for seq := info.State.FirstSeq; seq <= info.State.LastSeq && info.State.Msgs > 0; seq++ {
		m, err := s.GetMsg(ctx, seq)
		require.NoError(t, err)
		if m.Subject == mq.DLQSubject(data.ServiceName, auditConsumerDurable) {
			out[m.Header.Get(mq.HeaderID)] = m.Header.Get(mq.HeaderDLQReason)
		}
	}
	return out
}

// TestAuditConsumerIngest 覆盖 iam-audit 消费者的装配与落库语义（设计第 6.7 节、ADR-0028）。
func TestAuditConsumerIngest(t *testing.T) {
	e := startAuditServer(t)
	a := e.db.CreateTenant(t, testutil.TenantSpec{})
	b := e.db.CreateTenant(t, testutil.TenantSpec{})
	now := time.Now()

	// 正常记录：重复投递只落一行，计 inserted 一次、duplicate 一次。
	ok := auditITRecord(t, a, a, now.Add(-time.Minute))
	e.publish(t, ok, nil)
	require.Eventually(t, func() bool { return e.rows(t, a, ok.GetId()) == 1 }, auditITWait, 50*time.Millisecond)
	e.publish(t, ok, nil)
	require.Eventually(t, func() bool { return e.records(t, biz.AuditIngestDuplicate) == 1 }, auditITWait,
		50*time.Millisecond)
	assert.Equal(t, 1, e.rows(t, a, ok.GetId()), "重复投递只落一行")

	// 平台人员跨租户操作：原记录在本租户，副本在平台租户；重复投递两边都不再新增。
	cross := auditITRecord(t, a, biz.PlatformTenantID, now.Add(-2*time.Minute))
	mirrorID := audit.MirrorID(uuid.MustParse(cross.GetId()), biz.PlatformTenantID).String()
	e.publish(t, cross, nil)
	require.Eventually(t, func() bool { return e.rows(t, biz.PlatformTenantID, mirrorID) == 1 }, auditITWait,
		50*time.Millisecond)
	assert.Equal(t, 1, e.rows(t, a, cross.GetId()))
	assert.Zero(t, e.rows(t, a, mirrorID), "副本只写平台租户")
	var source, origin string
	require.NoError(t, e.db.App.InTx(db.WithTenant(t.Context(), biz.PlatformTenantID.String()),
		func(ctx context.Context) error {
			return e.db.App.Conn(ctx).Raw("SELECT source_id::text, origin_tenant_id::text FROM audit_log WHERE id = ?",
				mirrorID).Row().Scan(&source, &origin)
		}))
	assert.Equal(t, cross.GetId(), source)
	assert.Equal(t, a.String(), origin)
	assert.Equal(t, 1.0, e.counter(t, "iot_iam_audit_mirrors_total", nil))
	e.publish(t, cross, nil)
	require.Eventually(t, func() bool { return e.records(t, biz.AuditIngestDuplicate) == 2 }, auditITWait,
		50*time.Millisecond)
	assert.Equal(t, 1, e.rows(t, biz.PlatformTenantID, mirrorID), "副本幂等")
	assert.Equal(t, 1.0, e.counter(t, "iot_iam_audit_mirrors_total", nil), "副本已存在时不再计数")

	// 跨租户主键冲突：租户 b 的记录与租户 a 的已落库记录同一 (id, occur_time)，ack 且计 duplicate_tenant_mismatch。
	clash := proto.Clone(ok).(*eventv1.AuditRecord)
	clash.TenantId, clash.ActorTenantId = b.String(), b.String()
	e.publish(t, clash, nil)
	require.Eventually(t, func() bool { return e.records(t, biz.AuditIngestTenantMismatch) == 1 }, auditITWait,
		50*time.Millisecond)
	assert.Zero(t, e.rows(t, b, clash.GetId()))

	// 29 天前的记录（DLQ 重放）正常落库。部署中 iam 持续运行，上月分区早已建好；测试库只预建了当前月起的分区，
	// 先以记录的发生时间为时钟执行一次分区维护，补上记录所在月份的分区（与运行日期无关）。
	replayAt := now.Add(-29 * 24 * time.Hour)
	pm, err := db.NewPartman(e.db.Migrator, data.PartitionSpecs(e.db.Roles.App, e.cfg.Audit.Retention,
		e.cfg.LoginLog.Retention), db.WithPartmanClock(clock.NewFake(replayAt)))
	require.NoError(t, err)
	_, err = pm.Maintain(t.Context())
	require.NoError(t, err)
	replay := auditITRecord(t, a, a, replayAt)
	e.publish(t, replay, func(_ *string, h nats.Header) { h.Set(mq.HeaderReplay, "1") })
	require.Eventually(t, func() bool { return e.rows(t, a, replay.GetId()) == 1 }, auditITWait, 50*time.Millisecond)

	// 非法记录一律进 dlq.iam.iam-audit（Iot-Dlq-Reason 为 permanent），不落库。
	type invalidCase struct {
		name   string
		rec    *eventv1.AuditRecord
		mutate func(subject *string, h nats.Header)
	}
	invalid := []invalidCase{
		{"id 与 ce-id 不一致", auditITRecord(t, a, a, now), func(_ *string, h nats.Header) {
			h.Set(mq.HeaderID, idgen.NewString())
		}},
		{"source 与主题不符", auditITRecord(t, a, a, now), func(subject *string, _ nats.Header) {
			*subject = mq.AuditSubject("device", "user", "updated")
		}},
		{"tenant 与 ce-tenant 不符", auditITRecord(t, a, a, now), func(_ *string, h nats.Header) {
			h.Set(mq.HeaderTenant, b.String())
		}},
		{"操作者租户为第三个租户", auditITRecord(t, a, idgen.New(), now), nil},
		{"发生时间过旧", auditITRecord(t, a, a, now.Add(-31*24*time.Hour)), nil},
		{"发生时间过新", auditITRecord(t, a, a, now.Add(10*time.Minute)), nil},
	}
	ceIDs := make([]string, len(invalid))
	for i, c := range invalid {
		ceIDs[i] = e.publish(t, c.rec, c.mutate)
	}
	var dlq map[string]string
	require.Eventually(t, func() bool {
		dlq = e.dlq(t)
		return len(dlq) == len(invalid)
	}, auditITWait, 100*time.Millisecond, "非法记录进 DLQ")
	for i, c := range invalid {
		reason, ok := dlq[ceIDs[i]]
		require.True(t, ok, c.name)
		assert.True(t, strings.HasPrefix(reason, mq.DLQReasonPermanent), "%s: %q", c.name, reason)
		assert.Zero(t, e.rows(t, a, c.rec.GetId()), c.name)
	}
	assert.Equal(t, float64(len(invalid)), e.records(t, biz.AuditIngestRejected))

	// 不认识的 ce-type：跳过（Ack，计 skipped），不进 DLQ、不落库。
	skipped := e.counter(t, "iot_mq_messages_handled_total", map[string]string{
		"consumer": auditConsumerDurable,
		"result":   mq.ResultSkipped,
	})
	other := auditITRecord(t, a, a, now)
	e.publish(t, other, func(_ *string, h nats.Header) { h.Set(mq.HeaderType, "iot.audit.record.archived.v1") })
	require.Eventually(t, func() bool {
		return e.counter(t, "iot_mq_messages_handled_total", map[string]string{
			"consumer": auditConsumerDurable, "result": mq.ResultSkipped,
		}) == skipped+1
	}, auditITWait, 50*time.Millisecond)
	assert.Len(t, e.dlq(t), len(invalid), "跳过的消息不进 DLQ")
	assert.Zero(t, e.rows(t, a, other.GetId()))

	// iam 自身经 outbox 发布的审计也由本消费者落库，inserted 只断言下界。
	assert.GreaterOrEqual(t, e.records(t, biz.AuditIngestInserted), 3.0, "正常、跨租户、重放三条新写入")
	assert.Equal(t, 2.0, e.records(t, biz.AuditIngestDuplicate))
	assert.Equal(t, 1.0, e.records(t, biz.AuditIngestTenantMismatch))
}
