//go:build e2e

package e2e

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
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
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/session"
	device "github.com/linxin2429/Starling/sdk/device-go"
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
		Access: &productv1.AccessConfig{AuthTypes: []productv1.AuthType{
			productv1.AuthType_AUTH_TYPE_DEVICE_SECRET, productv1.AuthType_AUTH_TYPE_X509,
		}},
	})
	d := owner.createDevice(t, p.GetName(), "pump-x509").GetDevice()
	connector := pkiInternal(t, e, "connector")
	roots := sdkRoots(t, e["PKI_TRUST_FILE"])
	issued, leaf, issuer := owner.issueCertificate(t, d, roots)
	binding := resolveBinding(t, connector, tenant.id, issued)
	assert.Equal(t, d.GetName(), "devices/"+binding.GetDeviceId())
	generated, credential := owner.generateCertificate(t, d, roots)
	assert.NotEqual(t, generated.GetFingerprintSha256(), issued.GetFingerprintSha256())
	before := owner.certificates(t, d)
	require.Len(t, before.GetDeviceCertificates(), 2)
	t.Run("租户、范围、签发前核对与服务授权", func(t *testing.T) {
		scoped := owner.tenantOperator(t, tenant, &iamv1.Role{
			Code: "certoperator", DisplayName: "仅管理本人的设备证书", DataScope: iamv1.DataScope_DATA_SCOPE_SELF,
			Permissions: []string{"pki:deviceCertificate:read", "pki:deviceCertificate:issue", "pki:deviceCertificate:generate", "pki:deviceCertificate:revoke"},
		})
		reader := owner.tenantOperator(t, tenant, &iamv1.Role{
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
	t.Run("吊销断开证书会话、拒绝重连且不影响密钥会话", func(t *testing.T) {
		owner.verifyMQTTRevocation(t, p.GetName(), roots)
	})
	t.Run("删除后同名重建不继承旧指纹", func(t *testing.T) {
		devices := deviceInternal(t, e, "connector")
		lookup := &devicev1.ResolveDeviceAuthContextRequest{ProductKey: d.GetProductKey(), DeviceName: d.GetDeviceName()}
		prior, err := devices.ResolveDeviceAuthContext(probeCtx(t), lookup)
		require.NoError(t, err)
		require.Equal(t, d.GetName(), "devices/"+prior.GetDeviceId())

		// 先在节点二预热旧身份和证书绑定，由节点一接管。删除踢线发给节点一，随后回到节点二重连。
		remote := certificateClient(t, d, credential, "CONNECTOR2_MQTTS_PORT")
		warm := connectSession(t, remote)
		original := owner.readSession(t, d)
		takeover := time.Now()
		active := connectSession(t, certificateClient(t, d, credential, "CONNECTOR1_MQTTS_PORT"))
		warm.expectDisconnect(t, takeover, 0x8e)
		require.NotEqual(t, original.GetNode(), owner.readSession(t, d).GetNode())
		path := "/api/v1/" + d.GetName()
		deleted := time.Now()
		r := owner.call(t, http.MethodDelete, path, nil)
		require.Equal(t, 2, r.status/100, r.body.Reason)
		active.expectDisconnect(t, deleted, 0x98)
		checkWatermark := deletedWatermark(t, d, prior)

		replacement := owner.createDevice(t, p.GetName(), d.GetDeviceName()).GetDevice()
		require.NotEqual(t, d.GetName(), replacement.GetName())
		current, err := devices.ResolveDeviceAuthContext(probeCtx(t), lookup)
		require.NoError(t, err)
		require.Equal(t, replacement.GetName(), "devices/"+current.GetDeviceId())
		require.Less(t, current.GetRevision(), prior.GetRevision()+1, "新设备的 revision 应低于旧设备删除水位，才能覆盖错误下调场景")
		old := resolveBinding(t, connector, tenant.id, generated)
		require.Equal(t, prior.GetDeviceId(), old.GetDeviceId())
		require.NotEqual(t, current.GetDeviceId(), old.GetDeviceId())
		// 旧证书仍有效且未吊销，必须因绑定到旧 UUID 被拒，不能用新设备的 revision 下调旧水位。
		expectCredentialDenied(t, remote, 0x86)
		checkWatermark()
		assert.Empty(t, owner.certificates(t, replacement).GetDeviceCertificates())
		fresh, freshCredential := owner.generateCertificate(t, replacement, roots)
		require.Equal(t, current.GetDeviceId(), resolveBinding(t, connector, tenant.id, fresh).GetDeviceId())
		remote.Credential = freshCredential
		events, stop := startCredentialClient(t, remote, true)
		live := owner.readSession(t, replacement)
		require.Equal(t, original.GetNode(), live.GetNode())
		checkWatermark()
		// ALL 范围的管理员仍可吊销原设备上的证书，不影响同名新设备。
		owner.revoke(t, generated, uuid.NewV4().String())
		require.Equal(t, current.GetDeviceId(), resolveBinding(t, connector, tenant.id, fresh).GetDeviceId())
		require.Equal(t, live.GetConnectionId(), owner.readSession(t, replacement).GetConnectionId())
		require.Empty(t, events, "吊销原证书不能断开同名新设备")
		stop()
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

func (a tenantAPI) generateCertificate(t *testing.T, d *devicev1.Device, roots *x509.CertPool) (*pkiv1.DeviceCertificate, device.Credential) {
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
	leaf, issuer := verifyDeviceLeaf(t, c, d, roots, key)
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
	return c, certificateCredential(leaf, issuer, key)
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

func (a tenantAPI) tenantOperator(t *testing.T, tenant e2eTenant, spec *iamv1.Role) tenantAPI {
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

// credentialDisconnect 在 SDK 回调处计时，避免网关响应与 MQTT 断开信号先后到达影响计量。
type credentialDisconnect struct {
	device.Disconnect
	at time.Time
}

// startCredentialClient 每次使用全新的 SDK 客户端，断开后可立即携带原凭据发起一次新连接。
func startCredentialClient(t *testing.T, cfg device.Config, online bool) (<-chan credentialDisconnect, func()) {
	t.Helper()
	events := make(chan credentialDisconnect, 1)
	c, err := device.New(cfg, device.WithHooks(device.Hooks{Disconnected: func(d device.Disconnect) {
		select {
		case events <- credentialDisconnect{d, time.Now()}:
		default:
		}
	}}))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	stop := sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			assert.ErrorIs(t, err, context.Canceled)
		case <-time.After(10 * time.Second):
			t.Error("设备 SDK 取消后没有退出")
		}
	})
	t.Cleanup(stop)
	if online {
		waitCtx, end := context.WithTimeout(ctx, 15*time.Second)
		defer end()
		require.NoError(t, c.WaitOnline(waitCtx))
		require.Empty(t, events, "设备应在首次尝试时上线")
	}
	return events, stop
}

// deletedWatermark 核实删除事件已持久化到旧身份的水位键，并返回重连后核对水位与逐节点下调计数的断言。
func deletedWatermark(t *testing.T, d *devicev1.Device, prior *devicev1.DeviceAuthContext) func() {
	t.Helper()
	tenantID, err := idgen.Parse(prior.GetTenantId())
	require.NoError(t, err)
	deviceID, err := idgen.Parse(prior.GetDeviceId())
	require.NoError(t, err)
	key := session.Key(d.GetProductKey(), d.GetDeviceName()) + ":wm:" + idgen.Compact(tenantID) + ":" + idgen.Compact(deviceID)
	store := valkeyClient(t)
	want := prior.GetRevision() + 1
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		ctx, cancel := context.WithTimeout(t.Context(), probeTimeout)
		defer cancel()
		got, err := store.Get(ctx, key).Int64()
		require.NoError(c, err)
		require.Equal(c, want, got)
	}, probeTimeout, iamPollInterval, "未观察到删除事件的吊销水位")

	e := requireEnv(t, "HTTP_CHECKS")
	nodes := make(map[string]string)
	for _, item := range splitList(e["HTTP_CHECKS"]) {
		name, endpoint, _ := strings.Cut(item, "=")
		if name == "connector-1" || name == "connector-2" {
			base, ok := strings.CutSuffix(endpoint, "/readyz")
			require.True(t, ok)
			nodes[name] = base
		}
	}
	require.Len(t, nodes, 2)
	require.NotEqual(t, nodes["connector-1"], nodes["connector-2"])
	counts := func() map[string]float64 {
		t.Helper()
		values := make(map[string]float64, len(nodes))
		for name, base := range nodes {
			n, err := metricTotal(probeCtx(t), base, "iot_connector_revocation_watermark_regressions_total")
			require.NoError(t, err, "%s 水位下调计数", name)
			values[name] = n
		}
		return values
	}
	before := counts()
	return func() {
		t.Helper()
		got, err := store.Get(probeCtx(t), key).Int64()
		require.NoError(t, err)
		require.Equal(t, want, got, "同名重建后旧设备的吊销水位发生变化")
		require.Equal(t, before, counts(), "接入节点执行了错误的吊销水位下调")
	}
}

func certificateCredential(leaf, issuer *x509.Certificate, key *ecdsa.PrivateKey) device.Credential {
	return device.Certificate(tls.Certificate{
		Certificate: [][]byte{leaf.Raw, issuer.Raw}, PrivateKey: key, Leaf: leaf,
	})
}

func certificateClient(t *testing.T, d *devicev1.Device, credential device.Credential, port string) device.Config {
	t.Helper()
	e := requireEnv(t, "HOST", port, "MQTT_TRUST_FILE")
	return device.Config{
		ProductKey:      d.GetProductKey(),
		DeviceName:      d.GetDeviceName(),
		Endpoints:       []string{"tls://" + net.JoinHostPort(e["HOST"], e[port])},
		TLS:             &tls.Config{RootCAs: sdkRoots(t, e["MQTT_TRUST_FILE"]), MinVersion: tls.VersionTLS12},
		ProtocolVersion: device.MQTT5,
		Credential:      credential,
	}
}

func (a tenantAPI) verifyMQTTRevocation(t *testing.T, product string, roots *x509.CertPool) {
	t.Helper()
	created := a.createDevice(t, product, "pump-revoke")
	d := created.GetDevice()
	req, key := issueFor(t, d)
	var cert pkiv1.DeviceCertificate
	a.call(t, http.MethodPost, certificatesPath+":issue", req).decodePrivate(t, &cert)
	leaf, issuer := verifyDeviceLeaf(t, &cert, d, roots, key)
	cfg := certificateClient(t, d, certificateCredential(leaf, issuer, key), "CONNECTOR1_MQTTS_PORT")
	events, stop := startCredentialClient(t, cfg, true)
	begin := time.Now()
	a.revoke(t, &cert, uuid.NewV4().String())
	select {
	case event := <-events:
		require.True(t, event.Online)
		require.Equal(t, "server", event.By)
		require.Equal(t, byte(0x98), event.Code)
		require.False(t, event.at.Before(begin))
		require.LessOrEqual(t, event.at.Sub(begin), 5*time.Second)
		t.Logf("提交吊销至 MQTT 断开耗时 %s，原因码 0x%02x", event.at.Sub(begin), event.Code)
	case <-time.After(5 * time.Second):
		t.Fatal("证书吊销后未及时断开 MQTT 会话")
	}
	stop()
	rejected, stop := startCredentialClient(t, cfg, false)
	select {
	case event := <-rejected:
		require.False(t, event.Online)
		require.Zero(t, event.AcceptedAt)
		require.Equal(t, "server", event.By)
		// CRL 更新前由指纹绑定拒绝，更新后由 CRL 拒绝。依赖不可用的 0x88 不算认证失败。
		require.Contains(t, []byte{0x86, 0x87}, event.Code)
		require.Equal(t, "long", event.Class)
	case <-time.After(10 * time.Second):
		t.Fatal("携带已吊销证书重连没有得到 CONNACK 拒绝")
	}
	stop()

	// 同一设备只能有一个会话，改用设备密钥上线后再吊销该设备的另一张证书。
	second, _ := a.generateCertificate(t, d, roots)
	cfg.Credential = device.DeviceSecret(created.GetDeviceSecret())
	secretEvents, stop := startCredentialClient(t, cfg, true)
	before := a.readSession(t, d)
	a.revoke(t, second, uuid.NewV4().String())
	select {
	case event := <-secretEvents:
		t.Fatalf("证书吊销错误中断密钥会话，原因码 0x%02x", event.Code)
	case <-time.After(5 * time.Second):
	}
	after := a.readSession(t, d)
	assert.Equal(t, before.GetEpoch(), after.GetEpoch())
	assert.Equal(t, before.GetConnectionId(), after.GetConnectionId())
	stop()
}
