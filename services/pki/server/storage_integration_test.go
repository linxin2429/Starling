//go:build integration

package server

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/pki/conf"
	"github.com/linxin2429/Starling/services/pki/internal/data"
)

func (e *testEnv) delivery(t *testing.T, c *pkiv1.DeviceCertificate) {
	t.Helper()
	ctx := t.Context()
	counts := map[string]int64{
		"audit.pki.certificate.generated": 1, "audit.pki.certificate.issued": 1, "audit.pki.certificate.revoked": 1,
		"dom.pki.certificate.revoked": 1, "audit.pki.ca.crl_signed": 2, "audit.pki.ca.imported": 3,
	}
	require.Eventually(t, func() bool {
		var pending, checked int
		err := e.admin.QueryRow(ctx, `SELECT count(*) FILTER (WHERE published_at IS NULL),
   count(*) FILTER (WHERE subject = 'audit.pki.ca.expiry_checked') FROM mq_outbox`).Scan(&pending, &checked)
		return err == nil && pending == 0 && checked > 0
	}, 12*time.Second, 50*time.Millisecond)
	for subject, want := range counts {
		var n int64
		require.NoError(t, e.admin.QueryRow(ctx,
			"SELECT count(*) FROM mq_outbox WHERE subject = $1", subject).Scan(&n))
		assert.Equal(t, want, n, subject)
	}
	cert := uuid.MustParse(strings.TrimPrefix(c.GetName(), "deviceCertificates/"))
	latest := e.latest(t, cert, e.tenant)
	require.True(t, latest.GetResolved())
	var resolved int
	require.NoError(t, e.admin.QueryRow(ctx,
		"SELECT count(*) FROM security_sample WHERE subject_id=$1 AND resolved", cert).Scan(&resolved))
	require.Equal(t, 1, resolved)
	var leaked int
	require.NoError(t, e.admin.QueryRow(ctx, `SELECT count(*) FROM mq_outbox
  WHERE position('PRIVATE KEY'::bytea IN payload)>0 OR position('CERTIFICATE'::bytea IN payload)>0`).Scan(&leaked))
	assert.Zero(t, leaked)
	nc, err := nats.Connect(e.nats)
	require.NoError(t, err)
	defer nc.Close()
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	stream, err := js.Stream(ctx, "DOMAIN")
	require.NoError(t, err)
	msg, err := stream.GetLastMsgForSubject(ctx, "dom.pki.certificate.revoked")
	require.NoError(t, err)
	var domain eventv1.DomainEvent
	require.NoError(t, proto.Unmarshal(msg.Data, &domain))
	require.Equal(t, domain.GetId(), msg.Header.Get("Nats-Msg-Id"))
	require.Equal(t, e.tenant, domain.GetTenantId())
	require.Equal(t, "certificate", domain.GetAggregateType())
	require.Equal(t, int64(2), domain.GetAggregateVersion())
	var payload pkiv1.CertificateRevokedPayload
	require.NoError(t, domain.GetPayload().UnmarshalTo(&payload))
	require.Equal(t, c.GetName(), "deviceCertificates/"+payload.GetCertificateId())
	require.Equal(t, c.GetFingerprintSha256(), payload.GetFingerprintSha256())
	require.NotEmpty(t, e.adminGet(t, "/healthz"))
	body := e.adminGet(t, "/metrics")
	for _, metric := range []string{
		"iot_pki_operations_total", "iot_pki_expiry_check_timestamp_seconds", "iot_pki_security_samples_total",
		"iot_pki_internal_calls_total", "iot_pki_issuer_expiration_timestamp_seconds",
	} {
		assert.Contains(t, body, metric)
	}
	e.rootExpiry(t, body)
	assert.NotContains(t, body, c.GetFingerprintSha256())
	assert.NotContains(t, body, e.tenant)
}

func (e *testEnv) privileges(t *testing.T, c *pkiv1.DeviceCertificate) {
	t.Helper()
	ctx := t.Context()
	var missing int
	require.NoError(t, e.admin.QueryRow(ctx, `SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
  LEFT JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
  WHERE n.nspname='public' AND c.relkind='r' AND c.relname<>'goose_db_version'
  AND (obj_description(c.oid,'pg_class') IS NULL OR col_description(c.oid,a.attnum) IS NULL)`).Scan(&missing))
	require.Zero(t, missing)
	for _, table := range []string{"pki_request", "device_certificate"} {
		var count int
		query := "SELECT count(*) FROM " + table
		require.Error(t, e.app.Conn(ctx).Raw(query).Row().Scan(&count))
		foreign := db.WithTenant(ctx, idgen.NewString())
		require.NoError(t, e.app.InTx(foreign, func(ctx context.Context) error {
			return e.app.Conn(ctx).Raw(query).Row().Scan(&count)
		}))
		assert.Zero(t, count, table)
		require.NoError(t, e.app.InTx(db.WithTenant(ctx, e.tenant), func(ctx context.Context) error {
			return e.app.Conn(ctx).Raw(query).Row().Scan(&count)
		}))
		assert.Equal(t, 2, count, table)
	}
	for _, test := range []struct {
		pool  *db.DB
		query string
	}{
		{e.app, "UPDATE pki_ca SET active=false"},
		{e.app, "DELETE FROM device_certificate"},
		{e.app, "UPDATE device_certificate SET device_id=id"},
		{e.importer, "UPDATE pki_ca SET crl_number=0"},
		{e.importer, "SELECT id FROM device_certificate"},
		{e.platform, "SELECT device_id FROM device_certificate"},
		{e.platform, "SELECT value FROM security_sample"},
		{e.platform, "SELECT certificate_pem FROM device_certificate"},
		{e.app, "UPDATE security_sample SET value=0"},
		{e.importer, "SELECT tenant_id FROM security_sample"},
		{e.platform, "UPDATE pki_ca SET active=false"},
		{e.platform, "SELECT digest FROM pki_request"},
	} {
		err := test.pool.InTx(db.WithTenant(ctx, e.tenant), func(ctx context.Context) error {
			return test.pool.Conn(ctx).Exec(test.query).Error
		})
		assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(db.MapError(err)), test.query)
	}
	var n int
	require.NoError(t, e.platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		return e.platform.Conn(ctx).Raw("SELECT count(serial_number) FROM device_certificate WHERE issuer_id = ?",
			c.GetIssuerId()).Row().Scan(&n)
	}))
	require.Equal(t, 2, n)
}

func (e *testEnv) rotate(t *testing.T, first *pkiv1.DeviceCertificate) {
	t.Helper()
	manifest := filepath.Join(e.dir, "pki.json")
	old, err := os.ReadFile(manifest)
	require.NoError(t, err)
	e.iotctl(t, "ca", "rotate", "intermediate", "--dir", e.dir)
	require.NoError(t, ImportCA(t.Context(), e.config, e.dir))
	c := e.generated(t)
	require.NotEqual(t, first.GetIssuerId(), c.GetIssuerId())
	list, err := e.internal.ResolveCertificateRevocationList(e.backend(t),
		&pkiv1.ResolveCertificateRevocationListRequest{IssuerId: first.GetIssuerId()})
	require.NoError(t, err)
	verifyCRL(t, first, list, 3)
	e.iotctl(t, "ca", "rotate", "root", "--dir", e.dir)
	require.NoError(t, ImportCA(t.Context(), e.config, e.dir))
	e.rewrap(t, first)
	require.NoError(t, os.WriteFile(manifest, old, 0o600))
	require.Error(t, ImportCA(t.Context(), e.config, e.dir))
	corrupt := strings.Replace(string(old), "intermediate-ca-g1.key.sealed", "../unexpected", 1)
	require.NoError(t, os.WriteFile(manifest, []byte(corrupt), 0o600))
	require.Error(t, ImportCA(t.Context(), e.config, e.dir))
}

// atomicWrites 通过真实拒绝写审计模拟业务写入之后的异常，检查证书和幂等键均未提交。
func (e *testEnv) atomicWrites(t *testing.T) {
	t.Helper()
	ctx := e.clientContext(t, principal.ScopeAll)
	req := &pkiv1.GenerateDeviceCertificateRequest{ProductKey: productKey, DeviceName: deviceName, RequestId: uuid.NewString()}
	_, err := e.admin.Exec(ctx, "REVOKE INSERT ON mq_outbox FROM "+e.pg.AppRole())
	require.NoError(t, err)
	response, err := e.api.GenerateDeviceCertificate(ctx, req)
	require.Error(t, err)
	require.True(t, response == nil)
	var n int
	require.NoError(t, e.admin.QueryRow(ctx, "SELECT count(*) FROM device_certificate").Scan(&n))
	require.Equal(t, 2, n)
	_, err = e.admin.Exec(ctx, "GRANT INSERT ON mq_outbox TO "+e.pg.AppRole())
	require.NoError(t, err)
	var group errgroup.Group
	results := make(chan bool, 8) // 每个竞争者仅写入一次，等待组完成后汇总
	for range cap(results) {
		group.Go(func() error {
			r, err := e.api.GenerateDeviceCertificate(ctx, req)
			if err != nil && errorx.ReasonOf(grpcx.FromError(err)) != errorx.ReasonConflict {
				return err
			}
			results <- r.GetPrivateKeyPem() != ""
			return nil
		})
	}
	require.NoError(t, group.Wait())
	close(results)
	success := 0
	for ok := range results {
		if ok {
			success++
		}
	}
	require.Equal(t, 1, success)
	require.NoError(t, e.admin.QueryRow(ctx, "SELECT count(*) FROM device_certificate").Scan(&n))
	require.Equal(t, 3, n)
	_, err = e.admin.Exec(ctx, "UPDATE pki_request SET expire_time=created_at WHERE request_id=$1", req.GetRequestId())
	require.NoError(t, err)
	r, err := e.api.GenerateDeviceCertificate(ctx, req)
	require.NoError(t, err)
	require.NotEmpty(t, r.GetPrivateKeyPem())
}

// rewrap 在测试自己的临时密钥环退役 v1，确认三代中间 CA 的 DEK 已全部切换到 v2。
func (e *testEnv) rewrap(t *testing.T, first *pkiv1.DeviceCertificate) {
	t.Helper()
	ctx := t.Context()
	dir := filepath.Join(filepath.Dir(e.dir), "kek")
	e.iotctl(t, "kek", "rotate", "--dir", dir)
	e.iotctl(t, "kek", "rewrap", "--pki-dir", e.dir)
	require.NoError(t, ImportCA(ctx, e.config, e.dir))
	var n int
	require.NoError(t, e.admin.QueryRow(ctx, "SELECT count(*) FROM pki_ca WHERE kek_version=2").Scan(&n))
	require.Equal(t, 3, n)
	e.iotctl(t, "kek", "retire", "--dir", dir, "--version", "1", "--pki-dir", e.dir)
	cfg, err := conf.LoadImport(e.config)
	require.NoError(t, err)
	kms, err := crypto.NewKMS(cfg.KMS, nil)
	require.NoError(t, err)
	store, err := data.New(e.app, e.platform, kms, clock.Real(), nil, nil)
	require.NoError(t, err)
	require.NoError(t, store.SignerReady(ctx))
	ctx = principal.WithPrincipal(ctx, &principal.Principal{Type: principal.TypeService, ID: "connector"})
	issuer, err := uuid.Parse(first.GetIssuerId())
	require.NoError(t, err)
	var group errgroup.Group
	numbers := make(chan int64, 6) // 每次并发签名最多写一个编号
	for range cap(numbers) {
		group.Go(func() error {
			crl, err := store.RevocationList(ctx, issuer)
			if err != nil {
				return err
			}
			numbers <- crl.Number
			return nil
		})
	}
	require.NoError(t, group.Wait())
	close(numbers)
	var seen []int64
	for n := range numbers {
		seen = append(seen, n)
	}
	require.ElementsMatch(t, []int64{4, 5, 6, 7, 8, 9}, seen)
}

// rollback 按值班手册恢复丢失的吊销与 CRL 水位，仅在独立的 PostgreSQL 测试容器执行。
func (e *testEnv) rollback(t *testing.T) *pkiv1.DeviceCertificate {
	t.Helper()
	ctx := t.Context()
	target, active, other := e.generated(t), e.generated(t), e.generated(t)
	_, err := e.api.RevokeDeviceCertificate(e.clientContext(t, principal.ScopeAll), &pkiv1.RevokeDeviceCertificateRequest{Name: target.GetName()})
	require.NoError(t, err)
	crl := func() *pkiv1.ResolveCertificateRevocationListResponse {
		t.Helper()
		r, err := e.internal.ResolveCertificateRevocationList(e.backend(t), &pkiv1.ResolveCertificateRevocationListRequest{IssuerId: target.GetIssuerId()})
		require.NoError(t, err)
		verifyCRL(t, target, r, r.GetNumber())
		return r
	}
	previous := crl().GetNumber()
	// 保存唯一已吊销证书的权威时间，再模拟主库回退。
	id := strings.TrimPrefix(target.GetName(), "deviceCertificates/")
	var revokedAt time.Time
	require.NoError(t, e.admin.QueryRow(ctx, "SELECT revoked_at FROM device_certificate WHERE tenant_id=$1 AND id=$2", e.tenant, id).Scan(&revokedAt))
	_, err = e.admin.Exec(ctx, "UPDATE device_certificate SET revoked_at=NULL, revision=1 WHERE tenant_id=$1 AND id=$2", e.tenant, id)
	require.NoError(t, err)
	_, err = e.admin.Exec(ctx, "UPDATE pki_ca SET crl_number=0")
	require.NoError(t, err)
	_, err = e.binding(t, target, e.tenant)
	require.NoError(t, err, "回退后绑定重新有效，恢复时必须保持流量隔离")

	for _, want := range []int64{1, 0} {
		tx, err := e.admin.Begin(ctx)
		require.NoError(t, err)
		t.Cleanup(func() {
			if err := tx.Rollback(context.WithoutCancel(ctx)); !errors.Is(err, pgx.ErrTxClosed) {
				assert.NoError(t, err)
			}
		})
		_, err = tx.Exec(ctx, `CREATE TEMPORARY TABLE revoked (
          tenant_id uuid NOT NULL, certificate_id uuid NOT NULL, revoked_at timestamptz NOT NULL,
          PRIMARY KEY (tenant_id, certificate_id)) ON COMMIT DROP`)
		require.NoError(t, err)
		_, err = tx.Exec(ctx, `INSERT INTO revoked (tenant_id,certificate_id,revoked_at)
            VALUES ($1,$2,$3),($4,$5,$3)`, e.tenant, id, revokedAt, idgen.NewString(), strings.TrimPrefix(other.GetName(), "deviceCertificates/"))
		require.NoError(t, err)
		tag, err := tx.Exec(ctx, `UPDATE device_certificate c
SET revoked_at = r.revoked_at, revision = 2, updated_at = now(), updated_by = 'system:pki'
FROM revoked r
WHERE c.tenant_id = r.tenant_id AND c.id = r.certificate_id AND c.revoked_at IS NULL`)
		require.NoError(t, err)
		require.Equal(t, want, tag.RowsAffected())
		_, err = tx.Exec(ctx, `UPDATE pki_ca
SET crl_number = GREATEST(crl_number, extract(epoch FROM now())::bigint), updated_at = now(), updated_by = 'system:pki'`)
		require.NoError(t, err)
		require.NoError(t, tx.Commit(ctx))
		var recovered time.Time
		require.NoError(t, e.admin.QueryRow(ctx, `SELECT revoked_at FROM device_certificate
            WHERE tenant_id=$1 AND id=$2 AND revision=2 AND updated_by='system:pki'`, e.tenant, id).Scan(&recovered))
		require.True(t, recovered.Equal(revokedAt))
		_, err = e.binding(t, target, e.tenant)
		reason(t, err, "PKI_CERTIFICATE_NOT_FOUND")
		_, err = e.binding(t, other, e.tenant)
		require.NoError(t, err, "其他租户的记录不匹配")
		next := crl().GetNumber()
		require.Greater(t, next, previous)
		previous = next
	}
	return active
}

func (e *testEnv) rootExpiry(t *testing.T, body string) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(e.dir, "root-ca-g1.crt"))
	require.NoError(t, err)
	block, _ := pem.Decode(raw)
	require.NotNil(t, block)
	root, err := x509.ParseCertificate(block.Bytes)
	require.NoError(t, err)
	_, sample, found := strings.Cut(body, "\niot_pki_root_expiration_timestamp_seconds ")
	require.True(t, found)
	value, _, _ := strings.Cut(sample, "\n")
	seconds, err := strconv.ParseFloat(value, 64)
	require.NoError(t, err)
	require.Equal(t, root.NotAfter.Unix(), int64(seconds))
	var n int
	require.NoError(t, e.admin.QueryRow(t.Context(),
		`SELECT count(*) FROM security_sample s JOIN pki_ca ca ON ca.id = s.subject_id`).Scan(&n))
	require.Zero(t, n)
}
