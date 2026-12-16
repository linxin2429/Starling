//go:build e2e

package e2e

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/mq"
)

const certificatesPath = "/api/v1/deviceCertificates"

// TestPKIOverGateway 使用独立信任根检查签发链。经网关操作证书，内部核验只使用 connector 身份。
func TestPKIOverGateway(t *testing.T) {
	e := requireEnv(t, "PKI_GRPC_ADDR", "PKI_TRUST_FILE", "DEVICE_GRPC_ADDR", "KEYS_DIR")
	g := newGateway(t)
	tenant, owner := g.tenantAdmin(t)
	other, outsider := g.tenantAdmin(t)
	p := owner.createProduct(t, &productv1.Product{
		DisplayName: "证书验收水泵", NodeType: productv1.NodeType_NODE_TYPE_DIRECT, Category: productWaterPump,
	})
	d := owner.createDevice(t, p.GetName(), "pump-x509").GetDevice()
	connector := pkiInternal(t, e, "connector")
	roots := x509.NewCertPool()
	bundle, err := os.ReadFile(e["PKI_TRUST_FILE"])
	require.NoError(t, err)
	require.True(t, roots.AppendCertsFromPEM(bundle))
	issued, leaf, issuer := owner.issueCertificate(t, d, roots)
	binding := resolveBinding(t, connector, tenant.id, issued)
	assert.Equal(t, d.GetName(), "devices/"+binding.GetDeviceId())
	generated := owner.generateCertificate(t, d, roots)
	assert.NotEqual(t, generated.GetFingerprintSha256(), issued.GetFingerprintSha256())
	before := owner.certificates(t, d)
	require.Len(t, before.GetDeviceCertificates(), 2)
	t.Run("租户、范围、签发前核对与服务授权", func(t *testing.T) {
		scoped := owner.pkiOperator(t, tenant, &iamv1.Role{
			Code: "certoperator", DisplayName: "仅管理本人的设备证书", DataScope: iamv1.DataScope_DATA_SCOPE_SELF,
			Permissions: []string{"pki:deviceCertificate:read", "pki:deviceCertificate:issue", "pki:deviceCertificate:generate", "pki:deviceCertificate:revoke"},
		})
		reader := owner.pkiOperator(t, tenant, &iamv1.Role{
			Code: "devicereader", DisplayName: "仅读取设备", DataScope: iamv1.DataScope_DATA_SCOPE_ALL,
			Permissions: []string{"device:device:read"},
		})
		path := "/api/v1/" + d.GetName()
		require.Equal(t, http.StatusOK, reader.call(t, http.MethodGet, path, nil).status)
		checkCertificateAccess(t, issued, d, reader, scoped, outsider)
		require.True(t, proto.Equal(before, owner.certificates(t, d)), "拒绝请求后，证书数量、版本和状态应保持不变")
		resolveBinding(t, connector, tenant.id, issued)
		assert.Equal(t, http.StatusForbidden, scoped.call(t, http.MethodGet, certificatesPath, nil).status)
		req := &pkiv1.ResolveCertificateBindingRequest{TenantId: other.id, FingerprintSha256: issued.GetFingerprintSha256()}
		_, err := connector.ResolveCertificateBinding(probeCtx(t), req)
		assert.Equal(t, "PKI_CERTIFICATE_NOT_FOUND", errorx.ReasonOf(err))
		req.TenantId = tenant.id
		_, err = pkiInternal(t, e, "apigw").ResolveCertificateBinding(probeCtx(t), req)
		assert.Equal(t, errorx.ReasonPermissionDenied, errorx.ReasonOf(err))
		missing := &pkiv1.GenerateDeviceCertificateRequest{ProductKey: d.GetProductKey(), DeviceName: "pump-not-found"}
		r := owner.call(t, http.MethodPost, certificatesPath+":generate", missing)
		assert.Equal(t, "PKI_DEVICE_NOT_FOUND", r.body.Reason)
		assertNoPrivateKey(t, r)
		var state devicev1.Device
		owner.call(t, http.MethodPost, path+":disable", &devicev1.DisableDeviceRequest{}).decode(t, &state)
		r = owner.call(t, http.MethodPost, certificatesPath+":generate", generateFor(d))
		assert.Equal(t, "PKI_DEVICE_DISABLED", r.body.Reason)
		assertNoPrivateKey(t, r)
		owner.call(t, http.MethodPost, path+":enable", &devicev1.EnableDeviceRequest{}).decode(t, &state)
	})
	t.Run("吊销事件、绑定即时失效与签名 CRL", func(t *testing.T) {
		owner.verifyRevocation(t, connector, tenant.id, issued, leaf, issuer)
	})
	t.Run("删除后同名重建不继承旧指纹", func(t *testing.T) {
		path := "/api/v1/" + d.GetName()
		r := owner.call(t, http.MethodDelete, path, nil)
		require.Equal(t, 2, r.status/100, r.body.Reason)
		replacement := owner.createDevice(t, p.GetName(), d.GetDeviceName()).GetDevice()
		require.NotEqual(t, d.GetName(), replacement.GetName())
		current, err := deviceInternal(t, e, "connector").ResolveDeviceAuthContext(probeCtx(t),
			&devicev1.ResolveDeviceAuthContextRequest{ProductKey: d.GetProductKey(), DeviceName: d.GetDeviceName()})
		require.NoError(t, err)
		old := resolveBinding(t, connector, tenant.id, generated)
		assert.Equal(t, d.GetName(), "devices/"+old.GetDeviceId())
		assert.NotEqual(t, current.GetDeviceId(), old.GetDeviceId())
		assert.Empty(t, owner.certificates(t, replacement).GetDeviceCertificates())
		fresh := owner.generateCertificate(t, replacement, roots)
		assert.Equal(t, current.GetDeviceId(), resolveBinding(t, connector, tenant.id, fresh).GetDeviceId())
		// ALL 范围的管理员仍可吊销原设备上的证书，不影响同名新设备。
		owner.revoke(t, generated, uuid.NewV4().String())
		require.Equal(t, current.GetDeviceId(), resolveBinding(t, connector, tenant.id, fresh).GetDeviceId())
		owner.revoke(t, fresh, uuid.NewV4().String())
	})
}

func pkiInternal(t *testing.T, e map[string]string, svc string) pkiv1.InternalServiceClient {
	t.Helper()
	cfg := grpcx.DefaultClientConfig("passthrough:///" + e["PKI_GRPC_ADDR"])
	cfg.MaxAttempts = 1
	conn, err := grpcx.Dial(cfg, backendTokens(t, e, svc+"dev1", svc))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, conn.Close()) })
	return pkiv1.NewInternalServiceClient(conn)
}

func resolveBinding(t *testing.T, client pkiv1.InternalServiceClient, tenant string, c *pkiv1.DeviceCertificate) *pkiv1.ResolveCertificateBindingResponse {
	t.Helper()
	bound, err := client.ResolveCertificateBinding(probeCtx(t), &pkiv1.ResolveCertificateBindingRequest{
		TenantId: tenant, FingerprintSha256: c.GetFingerprintSha256(),
	})
	require.NoError(t, err)
	assert.Equal(t, c.GetName(), "deviceCertificates/"+bound.GetCertificateId())
	assert.Equal(t, c.GetIssuerId(), bound.GetIssuerId())
	assert.Equal(t, c.GetExpireTime().AsTime(), bound.GetExpireTime().AsTime())
	return bound
}

func assertNoPrivateKey(t *testing.T, r gwReply) {
	t.Helper()
	// 禁止把完整响应送入断言的失败信息。
	assert.False(t, strings.Contains(r.raw, "privateKeyPem") || strings.Contains(r.raw, "private_key_pem") ||
		strings.Contains(r.raw, "PRIVATE KEY"), "响应意外包含私钥")
}

func verifyDeviceLeaf(t *testing.T, c *pkiv1.DeviceCertificate, d *devicev1.Device, roots *x509.CertPool, key *ecdsa.PrivateKey) (*x509.Certificate, *x509.Certificate) {
	t.Helper()
	assert.Equal(t, pkiv1.DeviceCertificate_STATE_ACTIVE, c.GetState())
	assert.Equal(t, d.GetName(), c.GetDevice())
	assert.NotEmpty(t, c.GetEtag())
	leafPEM, rest := pem.Decode([]byte(c.GetCertificatePem()))
	require.NotNil(t, leafPEM)
	require.Empty(t, rest)
	leaf, err := x509.ParseCertificate(leafPEM.Bytes)
	require.NoError(t, err)
	require.False(t, leaf.IsCA)
	require.True(t, key.PublicKey.Equal(leaf.PublicKey))
	assert.Equal(t, d.GetProductKey()+"."+d.GetDeviceName(), leaf.Subject.CommonName)
	assert.Equal(t, leaf.SerialNumber.Text(16), c.GetSerialNumber())
	fp := sha256.Sum256(leaf.Raw)
	require.Equal(t, hex.EncodeToString(fp[:]), c.GetFingerprintSha256())
	inter := x509.NewCertPool()
	require.True(t, inter.AppendCertsFromPEM([]byte(c.GetCaChainPem())))
	chains, err := leaf.Verify(x509.VerifyOptions{Roots: roots, Intermediates: inter, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
	require.NoError(t, err)
	require.NotEmpty(t, chains)
	require.Len(t, chains[0], 3)
	return leaf, chains[0][1]
}

func signedCSR(t *testing.T, key *ecdsa.PrivateKey, cn string) string {
	t.Helper()
	raw, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: cn}}, key)
	require.NoError(t, err)
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: raw}))
}

func issueFor(t *testing.T, d *devicev1.Device) (*pkiv1.IssueDeviceCertificateRequest, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	return &pkiv1.IssueDeviceCertificateRequest{
		ProductKey: d.GetProductKey(), DeviceName: d.GetDeviceName(),
		CsrPem:   signedCSR(t, key, d.GetProductKey()+"."+d.GetDeviceName()),
		Validity: durationpb.New(24 * time.Hour), RequestId: uuid.NewV4().String(),
	}, key
}

func (a tenantAPI) issueCertificate(t *testing.T, d *devicev1.Device, roots *x509.CertPool) (*pkiv1.DeviceCertificate, *x509.Certificate, *x509.Certificate) {
	t.Helper()
	req, key := issueFor(t, d)
	invalid := proto.CloneOf(req)
	invalid.CsrPem = signedCSR(t, key, "other.name")
	r := a.call(t, http.MethodPost, certificatesPath+":issue", invalid)
	require.Equal(t, "PKI_CSR_INVALID", r.body.Reason)
	var c, retry pkiv1.DeviceCertificate
	r = a.call(t, http.MethodPost, certificatesPath+":issue", req)
	assertNoPrivateKey(t, r)
	r.decodePrivate(t, &c)
	a.call(t, http.MethodPost, certificatesPath+":issue", req).decodePrivate(t, &retry)
	assert.Equal(t, c.GetName(), retry.GetName())
	leaf, issuer := verifyDeviceLeaf(t, &c, d, roots, key)
	return &c, leaf, issuer
}

func generateFor(d *devicev1.Device) *pkiv1.GenerateDeviceCertificateRequest {
	return &pkiv1.GenerateDeviceCertificateRequest{ProductKey: d.GetProductKey(), DeviceName: d.GetDeviceName(), RequestId: uuid.NewV4().String()}
}

func (a tenantAPI) generateCertificate(t *testing.T, d *devicev1.Device, roots *x509.CertPool) *pkiv1.DeviceCertificate {
	t.Helper()
	req := generateFor(d)
	h := gwWith(a.auth, map[string]string{"Idempotency-Key": uuid.NewV4().String()})
	var out pkiv1.GenerateDeviceCertificateResponse
	r := a.g.call(t, http.MethodPost, certificatesPath+":generate", req, h)
	r.decodePrivate(t, &out)
	block, _ := pem.Decode([]byte(out.GetPrivateKeyPem()))
	require.True(t, block != nil && block.Type == "PRIVATE KEY", "缺少 PKCS#8 私钥")
	private, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	require.NoError(t, err)
	key, ok := private.(*ecdsa.PrivateKey)
	require.True(t, ok && key.Curve == elliptic.P256())
	c := out.GetDeviceCertificate()
	verifyDeviceLeaf(t, c, d, roots, key)
	for _, headers := range []map[string]string{h, a.auth} {
		retry := a.g.call(t, http.MethodPost, certificatesPath+":generate", req, headers)
		assert.Equal(t, http.StatusConflict, retry.status)
		assertNoPrivateKey(t, retry)
	}
	r = a.call(t, http.MethodGet, "/api/v1/"+c.GetName(), nil)
	assertNoPrivateKey(t, r)
	var read pkiv1.DeviceCertificate
	r.decodePrivate(t, &read)
	assert.Equal(t, c.GetFingerprintSha256(), read.GetFingerprintSha256())
	return c
}

func certificateListPath(d *devicev1.Device) string {
	filter := "product_key=\"" + d.GetProductKey() + "\" AND device_name=\"" + d.GetDeviceName() + "\""
	return certificatesPath + "?filter=" + url.QueryEscape(filter)
}

func (a tenantAPI) certificates(t *testing.T, d *devicev1.Device) *pkiv1.ListDeviceCertificatesResponse {
	t.Helper()
	r := a.call(t, http.MethodGet, certificateListPath(d), nil)
	assertNoPrivateKey(t, r)
	var page pkiv1.ListDeviceCertificatesResponse
	r.decodePrivate(t, &page)
	return &page
}

func (a tenantAPI) pkiOperator(t *testing.T, tenant e2eTenant, spec *iamv1.Role) tenantAPI {
	t.Helper()
	var role iamv1.Role
	a.call(t, http.MethodPost, "/api/v1/roles", spec).decode(t, &role)
	var u iamv1.User
	a.call(t, http.MethodPost, "/api/v1/users", &iamv1.User{
		Username: spec.GetCode(), DisplayName: spec.GetDisplayName(), Password: iamInitialPassword, Roles: []string{role.GetName()},
	}).decode(t, &u)
	return tenantAPI{g: a.g, auth: a.g.firstLogin(t, tenant.code, u.GetUsername()).auth()}
}

// checkCertificateAccess 以相同的合法输入区分缺权、超出数据范围与跨租户。断言失败时不输出原始响应。
func checkCertificateAccess(t *testing.T, c *pkiv1.DeviceCertificate, d *devicev1.Device, reader, scoped, outsider tenantAPI) {
	t.Helper()
	path := "/api/v1/" + c.GetName()
	issue, _ := issueFor(t, d)
	for _, op := range []struct {
		name, method, path, hidden string
		body                       proto.Message
	}{
		{"Get", http.MethodGet, path, "PKI_CERTIFICATE_NOT_FOUND", nil},
		{"List", http.MethodGet, certificateListPath(d), "", nil},
		{"Issue", http.MethodPost, certificatesPath + ":issue", "PKI_DEVICE_NOT_FOUND", issue},
		{"Generate", http.MethodPost, certificatesPath + ":generate", "PKI_DEVICE_NOT_FOUND", generateFor(d)},
		{"Revoke", http.MethodPost, path + ":revoke", "PKI_CERTIFICATE_NOT_FOUND", &pkiv1.RevokeDeviceCertificateRequest{Etag: c.GetEtag()}},
	} {
		t.Run(op.name, func(t *testing.T) {
			r := reader.call(t, op.method, op.path, op.body)
			assertNoPrivateKey(t, r)
			require.Equal(t, http.StatusForbidden, r.status)
			assert.Equal(t, errorx.ReasonPermissionDenied, r.body.Reason)
			for _, a := range []tenantAPI{scoped, outsider} {
				r = a.call(t, op.method, op.path, op.body)
				assertNoPrivateKey(t, r)
				assert.False(t, strings.Contains(r.raw, c.GetFingerprintSha256()))
				if op.hidden != "" {
					require.Equal(t, http.StatusNotFound, r.status)
					assert.Equal(t, op.hidden, r.body.Reason)
					continue
				}
				var page pkiv1.ListDeviceCertificatesResponse
				r.decodePrivate(t, &page)
				assert.Zero(t, len(page.GetDeviceCertificates()))
				assert.Zero(t, page.GetTotalSize())
				assert.Empty(t, page.GetNextPageToken())
			}
		})
	}
}

func (a tenantAPI) revoke(t *testing.T, c *pkiv1.DeviceCertificate, id string) *pkiv1.DeviceCertificate {
	t.Helper()
	var revoked pkiv1.DeviceCertificate
	a.call(t, http.MethodPost, "/api/v1/"+c.GetName()+":revoke", &pkiv1.RevokeDeviceCertificateRequest{
		Etag: c.GetEtag(), RequestId: id,
	}).decodePrivate(t, &revoked)
	require.Equal(t, pkiv1.DeviceCertificate_STATE_REVOKED, revoked.GetState())
	require.NotNil(t, revoked.GetRevokeTime())
	return &revoked
}

// subscribeRevocations 先在服务器确认订阅，再提交吊销，避免快速的 outbox 投递越过订阅窗口。
func subscribeRevocations(t *testing.T) *nats.Subscription {
	t.Helper()
	e := requireEnv(t, "HOST", "NATS_PORT", "NATS_USER", "NATS_PASSWORD")
	cfg := mq.DefaultConfig()
	cfg.Name = "iot-e2e-pki"
	cfg.Servers = []string{"nats://" + net.JoinHostPort(e["HOST"], e["NATS_PORT"])}
	cfg.User, cfg.Password = e["NATS_USER"], e["NATS_PASSWORD"]
	ctx := probeCtx(t)
	c, err := mq.Connect(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, c.Close(context.WithoutCancel(ctx))) })
	sub, err := c.NATS().SubscribeSync("dom.pki.certificate.revoked")
	require.NoError(t, err)
	require.NoError(t, c.NATS().FlushWithContext(ctx))
	return sub
}

func checkRevokedEvent(t *testing.T, sub *nats.Subscription, tenant string, c *pkiv1.DeviceCertificate) {
	t.Helper()
	ctx := probeCtx(t)
	for {
		msg, err := sub.NextMsgWithContext(ctx)
		require.NoError(t, err)
		var event eventv1.DomainEvent
		require.NoError(t, proto.Unmarshal(msg.Data, &event))
		if event.GetTenantId() != tenant || "deviceCertificates/"+event.GetAggregateId() != c.GetName() {
			continue
		}
		assert.NotEmpty(t, event.GetId())
		assert.Equal(t, event.GetId(), msg.Header.Get(mq.HeaderMsgID))
		assert.Equal(t, "pki.certificate.revoked", event.GetType())
		var payload pkiv1.CertificateRevokedPayload
		require.NoError(t, event.GetPayload().UnmarshalTo(&payload))
		assert.Equal(t, c.GetFingerprintSha256(), payload.GetFingerprintSha256())
		assert.Equal(t, event.GetAggregateId(), payload.GetCertificateId())
		assert.Equal(t, c.GetDevice(), "devices/"+payload.GetDeviceId())
		assert.Equal(t, c.GetIssuerId(), payload.GetIssuerId())
		assert.Equal(t, c.GetRevokeTime().AsTime(), payload.GetRevokeTime().AsTime())
		return
	}
}

func (a tenantAPI) verifyRevocation(t *testing.T, client pkiv1.InternalServiceClient, tenant string, c *pkiv1.DeviceCertificate, leaf, issuer *x509.Certificate) {
	t.Helper()
	fetch := func() *x509.RevocationList {
		resp, err := client.ResolveCertificateRevocationList(probeCtx(t), &pkiv1.ResolveCertificateRevocationListRequest{IssuerId: c.GetIssuerId()})
		require.NoError(t, err)
		crl, err := x509.ParseRevocationList(resp.GetCrlDer())
		require.NoError(t, err)
		require.NoError(t, crl.CheckSignatureFrom(issuer))
		assert.Equal(t, resp.GetNumber(), crl.Number.Int64())
		assert.Equal(t, resp.GetIssuerId(), c.GetIssuerId())
		assert.True(t, crl.NextUpdate.After(crl.ThisUpdate))
		return crl
	}
	before := fetch()
	sub := subscribeRevocations(t)
	req := uuid.NewV4().String()
	revoked := a.revoke(t, c, req)
	_, err := client.ResolveCertificateBinding(probeCtx(t), &pkiv1.ResolveCertificateBindingRequest{
		TenantId: tenant, FingerprintSha256: c.GetFingerprintSha256(),
	})
	assert.Equal(t, "PKI_CERTIFICATE_NOT_FOUND", errorx.ReasonOf(err))
	repeat := a.revoke(t, c, req)
	assert.Equal(t, revoked.GetEtag(), repeat.GetEtag())
	checkRevokedEvent(t, sub, tenant, revoked)
	crl := fetch()
	assert.Positive(t, crl.Number.Cmp(before.Number))
	matches := 0
	for _, item := range crl.RevokedCertificateEntries {
		if item.SerialNumber.Cmp(leaf.SerialNumber) == 0 {
			matches++
		}
	}
	assert.Equal(t, 1, matches)
}
