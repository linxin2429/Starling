//go:build integration

package server

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/pki/conf"
	"github.com/linxin2429/Starling/services/pki/internal/data"
)

func (e *testEnv) addLeaves(t *testing.T, tenant string, n int, at, expiry time.Time) uuid.UUID {
	t.Helper()
	// 每个租户共用一台设备，确认签发新证书不会自动取代原证书。
	_, err := e.admin.Exec(t.Context(), `INSERT INTO device_certificate (
        id,tenant_id,device_id,product_key,device_name,issuer_id,serial_number,fingerprint,certificate_pem,
        start_time,expire_time,created_at,updated_at,created_by,updated_by)
        SELECT gen_random_uuid(),$1,$2,'aBcD123456','pump-001',$3,
        'f' || right(md5(random()::text),31),md5(random()::text) || md5(random()::text),'fixture',
        $4::timestamptz-interval '90 days',$5,$4,$4,'system:pki','system:pki'
        FROM generate_series(1,$6)`, tenant, idgen.New(), idgen.New(), at, expiry, n)
	require.NoError(t, err)
	var cert uuid.UUID
	require.NoError(t, e.admin.QueryRow(t.Context(),
		"SELECT id FROM device_certificate WHERE tenant_id=$1 ORDER BY id LIMIT 1", tenant).Scan(&cert))
	return cert
}

func TestSecuritySamples(t *testing.T) {
	ctx := t.Context()
	cfg := conf.DefaultConfig()
	e := &testEnv{cfg: &cfg, tenant: idgen.NewString(), config: "../../../configs/pki.yaml"}
	prepareDB(t, e)
	m, err := data.NewMetrics(prometheus.NewRegistry())
	require.NoError(t, err)
	at := time.Date(2026, 12, 3, 9, 30, 15, 123000, time.UTC)
	clk := clock.NewFake(at)
	store, err := data.New(e.app, e.platform, nil, clk, m, nil)
	require.NoError(t, err)
	cert := e.addLeaves(t, e.tenant, 101, at, at.Add(20*time.Hour))
	other := idgen.NewString()
	expired := e.addLeaves(t, other, 1, at, at.Add(-time.Microsecond))

	// 拒绝业务连接登记 outbox。证据一并回滚，平台任务仍有失败审计。
	_, err = e.admin.Exec(ctx, "REVOKE INSERT ON mq_outbox FROM "+e.pg.AppRole())
	require.NoError(t, err)
	require.Error(t, store.CollectSecurity(ctx))
	e.sampleCount(t, e.tenant, 0)
	e.sampleCount(t, other, 0)
	_, err = e.admin.Exec(ctx, "GRANT INSERT ON mq_outbox TO "+e.pg.AppRole())
	require.NoError(t, err)
	require.NoError(t, store.CollectSecurity(ctx))
	clk.Advance(time.Minute)
	require.NoError(t, store.CollectSecurity(ctx))
	e.sampleCount(t, e.tenant, 101)
	e.sampleCount(t, other, 1)
	s := e.latest(t, cert, e.tenant)
	require.EqualValues(t, 20*60*60, s.GetValue())
	require.False(t, s.GetResolved())
	require.EqualValues(t, -1, e.latest(t, expired, other).GetValue())

	clk.Advance(24 * time.Hour)
	require.NoError(t, store.CollectSecurity(ctx))
	e.sampleCount(t, e.tenant, 202)
	require.Negative(t, e.latest(t, cert, e.tenant).GetValue())
	// 旧副本在与上次采样相同的时刻吊销。补齐终态时须严格排在上一样本后，重复巡检不再发布。
	_, err = e.admin.Exec(ctx, "UPDATE device_certificate SET revoked_at=$1,revision=2 WHERE id=$2", clk.Now(), cert)
	require.NoError(t, err)
	require.NoError(t, store.CollectSecurity(ctx))
	require.NoError(t, store.CollectSecurity(ctx))
	terminal := e.latest(t, cert, e.tenant)
	require.True(t, terminal.GetResolved())
	require.Nil(t, terminal.Value)
	require.True(t, terminal.GetWindowEnd().AsTime().After(clk.Now()))
	e.sampleCount(t, e.tenant, 203)
	clk.Advance(31 * 24 * time.Hour)
	require.NoError(t, store.CollectSecurity(ctx))
	e.sampleCount(t, e.tenant, 102)
	e.sampleCount(t, other, 1)
	require.True(t, proto.Equal(terminal, e.latest(t, cert, e.tenant)))
	require.True(t, e.latest(t, expired, other).GetValue() < 0)
	var audits int
	require.NoError(t, e.admin.QueryRow(ctx,
		"SELECT count(*) FROM mq_outbox WHERE subject='audit.pki.security.collected'").Scan(&audits))
	assert.Equal(t, 7, audits)
}

func (e *testEnv) sampleCount(t *testing.T, tenant string, want int) {
	t.Helper()
	var n int
	require.NoError(t, e.app.InTx(db.WithTenant(t.Context(), tenant), func(ctx context.Context) error {
		return e.app.Conn(ctx).Raw("SELECT count(*) FROM security_sample").Row().Scan(&n)
	}))
	assert.Equal(t, want, n)
}

func (e *testEnv) latest(t *testing.T, cert uuid.UUID, tenant string) *eventv1.SecuritySample {
	t.Helper()
	s, _ := e.latestSecurityEvent(t, cert, tenant)
	return s
}

func (e *testEnv) latestSecurityEvent(t *testing.T, cert uuid.UUID, tenant string) (*eventv1.SecuritySample, *eventv1.DomainEvent) {
	t.Helper()
	var payload []byte
	var headerTime string
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT o.payload, o.headers->'ce-time'->>0 FROM security_sample s
        JOIN mq_outbox o ON o.id=s.event_id AND o.tenant_id=s.tenant_id
        WHERE s.tenant_id=$1 AND s.subject_id=$2 AND o.subject='dom.pki.security.sampled'
        AND o.ce_type='iot.pki.security.sampled.v1' ORDER BY s.window_end DESC LIMIT 1`, tenant, cert).Scan(&payload, &headerTime))
	var event eventv1.DomainEvent
	require.NoError(t, proto.Unmarshal(payload, &event))
	assert.Equal(t, "pki", event.GetSource())
	assert.Equal(t, "pki", event.GetActor().GetId())
	assert.Equal(t, tenant, event.GetTenantId())
	assert.Equal(t, "security", event.GetAggregateType())
	assert.Equal(t, cert.String(), event.GetAggregateId())
	assert.Zero(t, event.GetAggregateVersion())
	s := new(eventv1.SecuritySample)
	require.NoError(t, event.GetPayload().UnmarshalTo(s))
	assert.Equal(t, eventv1.SecuritySample_KIND_CERT_EXPIRING, s.GetKind())
	assert.Equal(t, eventv1.SecuritySample_SCOPE_LEAF, s.GetScope())
	assert.Equal(t, cert.String(), s.GetSubjectId())
	assert.True(t, s.GetComplete())
	assert.Nil(t, s.Limit)
	assert.Equal(t, 24*time.Hour, s.GetWindowEnd().AsTime().Sub(s.GetWindowStart().AsTime()))
	require.Equal(t, event.GetOccurTime().AsTime().Format(mq.TimeLayout), headerTime)
	require.False(t, s.GetWindowEnd().AsTime().After(event.GetOccurTime().AsTime()))
	return s, &event
}
