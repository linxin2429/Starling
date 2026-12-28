//go:build integration

package send

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/hex"
	"encoding/pem"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/egress"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// 三种消息代理共用的隔离夹具，只在宿主回环地址上分配临时端口。
func startBroker(
	t *testing.T, image string, ports []string, opts ...testcontainers.ContainerCustomizer,
) testcontainers.Container {
	t.Helper()
	loopback := testcontainers.WithHostConfigModifier(func(h *container.HostConfig) {
		h.PortBindings = make(network.PortMap)
		for _, port := range ports {
			h.PortBindings[network.MustParsePort(port)] = []network.PortBinding{{HostIP: netip.MustParseAddr("127.0.0.1")}}
		}
	})
	opts = append(opts, testcontainers.WithExposedPorts(ports...), loopback)
	ctr, err := testcontainers.Run(t.Context(), image, opts...)
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err)
	return ctr
}

type brokerPort struct {
	client *egress.Client
	addr   string
	tls    *tls.Config
}

// 每个用例使用独立的短期签发者，不写宿主文件或系统信任库。
type brokerTrust struct {
	ca    *x509.Certificate
	key   *ecdsa.PrivateKey
	roots *x509.CertPool
}

func newBrokerTrust(t *testing.T) brokerTrust {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	now := clock.Real().Now()
	tpl := &x509.Certificate{
		Subject:   pkix.Name{CommonName: "broker fixture"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign,
	}
	raw, err := x509.CreateCertificate(rand.Reader, tpl, tpl, key.Public(), key)
	require.NoError(t, err)
	ca, err := x509.ParseCertificate(raw)
	require.NoError(t, err)
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	return brokerTrust{ca, key, roots}
}

func (p brokerTrust) issue(t *testing.T, name string, usage x509.ExtKeyUsage, expired bool) ([]byte, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	now := clock.Real().Now()
	tpl := &x509.Certificate{
		Subject: pkix.Name{CommonName: name}, DNSNames: []string{name},
		NotBefore: now.Add(-30 * time.Minute), NotAfter: now.Add(30 * time.Minute),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage},
	}
	if expired {
		tpl.NotAfter = now.Add(-10 * time.Minute)
	}
	raw, err := x509.CreateCertificate(rand.Reader, tpl, p.ca, key.Public(), p.key)
	require.NoError(t, err)
	secret, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	return brokerPEM(raw), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: secret})
}

func brokerPEM(raw []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: raw})
}

func brokerFile(name string, data []byte) testcontainers.ContainerFile {
	// 官方代理进程为非 root 用户，文件仅存在于临时容器内。
	return testcontainers.ContainerFile{ContainerFilePath: name, Reader: bytes.NewReader(data), FileMode: 0o444}
}

// 仅给夹具端口授予回环许可，生产固定目标策略由适配器测试覆盖。
func mappedBroker(t *testing.T, ctr testcontainers.Container, port string) brokerPort {
	t.Helper()
	host, err := ctr.Host(t.Context())
	require.NoError(t, err)
	require.Contains(t, []string{"localhost", "127.0.0.1"}, host)
	mapped, err := ctr.MappedPort(t.Context(), port)
	require.NoError(t, err)
	require.NotZero(t, mapped.Num())
	cfg := egress.DefaultConfig()
	cfg.MaxRedirects = 0
	cfg.Policy = egress.PolicyConfig{
		AllowCIDRs: []string{"127.0.0.1/32"}, AllowHosts: []string{"127.0.0.1"},
		AllowedPorts: []int{int(mapped.Num())},
	}
	client, err := egress.NewClient(cfg)
	require.NoError(t, err)
	t.Cleanup(client.CloseIdleConnections)
	return brokerPort{client: client, addr: net.JoinHostPort("127.0.0.1", mapped.Port())}
}

func (p brokerPort) dial(t *testing.T) net.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	conn, err := p.client.Dialer().DialContext(ctx, "tcp", p.addr)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	deadline, ok := ctx.Deadline()
	require.True(t, ok)
	require.NoError(t, conn.SetDeadline(deadline))
	return conn
}

func (p brokerPort) open(t *testing.T) *session {
	t.Helper()
	raw := p.dial(t)
	require.NotNil(t, p.tls)
	conn := tls.Client(raw, p.tls)
	require.NoError(t, conn.HandshakeContext(t.Context()))
	return newSession(conn)
}

func (p brokerPort) withTLS(t *testing.T, a *attempt, trust brokerTrust) brokerPort {
	t.Helper()
	cfg, err := a.tlsConfig(a.m.Config.Host)
	require.NoError(t, err)
	cfg.RootCAs = trust.roots
	p.tls = cfg
	return p
}

func (p brokerPort) exchange(t *testing.T, a *attempt, kind, reason string) {
	t.Helper()
	o, err := a.exchange(t.Context(), p.open(t))
	require.NoError(t, err)
	require.Equal(t, kind, o.Kind, o.Reason)
	require.Equal(t, reason, o.Reason)
	require.True(t, a.started.Load())
	if kind == biz.Confirmed && a.m.Purpose == biz.Send {
		require.NotZero(t, o.Evidence)
	}
}

func verifyBrokerPayload(t *testing.T, m *biz.Material, payload []byte, signature, digest string) {
	t.Helper()
	sum := sha256.Sum256(payload)
	require.Equal(t, m.Payload, payload)
	require.Equal(t, hex.EncodeToString(sum[:]), digest)
	require.Equal(t, m.Signature, signature)
	require.NoError(t, egress.VerifySignature(signature, m.Credential.SigningKey, payload, m.EventTime, 0))
}

// 只丢弃首写后的真实响应，握手、凭据检查、元数据读取和实际写出保持不变。
type lostBrokerReply struct {
	reader    io.Reader
	attempt   *attempt
	discarded bool
}

func (r *lostBrokerReply) Read(dst []byte) (int, error) {
	n, err := r.reader.Read(dst)
	if n > 0 && r.attempt.started.Load() {
		r.discarded = true
		return 0, io.ErrUnexpectedEOF
	}
	return n, err
}

func brokerOutcome(t *testing.T, a *attempt, s *session) biz.Outcome {
	t.Helper()
	if a.m.Config.Protocol == biz.Kafka {
		return a.kafkaSession(t.Context(), s)
	}
	o, err := a.exchange(t.Context(), s)
	if err != nil {
		require.NotErrorIs(t, err, errAuth)
		return a.failure(err)
	}
	return o
}

func (p brokerPort) loseReply(t *testing.T, a *attempt) {
	t.Helper()
	s := p.open(t)
	lost := &lostBrokerReply{reader: s.r, attempt: a}
	s.r = bufio.NewReader(lost)
	o := brokerOutcome(t, a, s)
	require.True(t, lost.discarded)
	require.Equal(t, biz.Ambiguous, o.Kind)
	require.True(t, o.Fault)
	require.Zero(t, o.Evidence)
}

func (p brokerPort) expireBeforeWrite(t *testing.T, a *attempt) {
	t.Helper()
	// 登录成功后、发出消息前令本次许可到期。远端读取时同时核对没有这条记录。
	called := false
	a.start = func(context.Context) error {
		called = true
		a.m.PermitUntil = a.clock.Now()
		return nil
	}
	o := brokerOutcome(t, a, p.open(t))
	require.True(t, called)
	require.False(t, a.started.Load())
	require.Equal(t, biz.Deferred, o.Kind)
	require.Equal(t, "PERMIT_EXPIRED", o.Reason)
}

func subscribeMQTT(t *testing.T, subscriber *session, c *biz.Credential) {
	t.Helper()
	require.NoError(t, subscriber.write(mqttConnect(c)))
	ack, err := mqttRead(subscriber, 0x20)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(ack), 2)
	require.Equal(t, []byte{0, 0}, ack[:2])
	// 用独立会话订阅全部可见主题，等待 SUBACK 确认 QoS 1 后再启动发布者。
	require.NoError(t, subscriber.write([]byte{0x82, 7, 0, 1, 0, 0, 1, '#', 1}))
	suback, err := mqttRead(subscriber, 0x90)
	require.NoError(t, err)
	require.Equal(t, []byte{0, 1, 0, 1}, suback)
}

func mqttField(t *testing.T, b *bytes.Buffer) string {
	t.Helper()
	var n uint16
	require.NoError(t, binary.Read(b, binary.BigEndian, &n))
	require.GreaterOrEqual(t, b.Len(), int(n))
	return string(b.Next(int(n)))
}

func receiveMQTT(t *testing.T, subscriber *session, m *biz.Material) {
	t.Helper()
	raw, err := mqttRead(subscriber, 0x32)
	require.NoError(t, err)
	b := bytes.NewBuffer(raw)
	require.Equal(t, m.Config.Topic, mqttField(t, b))
	var packet uint16
	require.NoError(t, binary.Read(b, binary.BigEndian, &packet))
	require.NotZero(t, packet)
	size, err := binary.ReadUvarint(b)
	require.NoError(t, err)
	require.LessOrEqual(t, size, uint64(b.Len()))
	props := bytes.NewBuffer(b.Next(int(size)))
	got := make(map[string]string)
	for props.Len() > 0 {
		tag, err := props.ReadByte()
		require.NoError(t, err)
		require.Equal(t, byte(0x26), tag)
		key := mqttField(t, props)
		require.NotContains(t, got, key)
		got[key] = mqttField(t, props)
	}
	require.Len(t, got, 3)
	require.Equal(t, m.ActionID, got["messageId"])
	verifyBrokerPayload(t, m, b.Bytes(), got["signature"], got["payloadDigest"])
	require.NoError(t, subscriber.write(binary.BigEndian.AppendUint16([]byte{0x40, 2}, packet)))
}

// TestMQTTBroker 从真实订阅者核对重复投递的业务键、签名、载荷与主题 ACL。
func TestMQTTBroker(t *testing.T) {
	item := testAttempt(biz.MQTT, biz.Send)
	rotated := testAttempt(biz.MQTT, biz.Send)
	c := &item.m.Credential
	trust := newBrokerTrust(t)
	cert, key := trust.issue(t, item.m.Config.Host, x509.ExtKeyUsageServerAuth, false)
	//nolint:misspell // 官方镜像的可执行文件名、路径和用户均使用项目名的原始拼写。
	const setup = `cd /mosquitto/config
mosquitto_passwd -b -c users "$LOGIN" "$SECRET"
printf 'user %s\ntopic read #\ntopic write coolers\n' "$LOGIN" > acl
cat >test.conf <<'EOF'
listener 8883
certfile /broker.crt
keyfile /broker.key
tls_version tlsv1.2
allow_anonymous false
password_file /mosquitto/config/users
acl_file /mosquitto/config/acl
EOF
chown mosquitto:mosquitto users acl test.conf /broker.key
chmod 600 /broker.key
exec mosquitto -c test.conf`
	const image = "eclipse-mosquitto:2.0.22" //nolint:misspell // 官方镜像名称
	ctr := startBroker(t, image, []string{"8883/tcp"},
		testcontainers.WithFiles(brokerFile("/broker.crt", cert), brokerFile("/broker.key", key)),
		testcontainers.WithEnv(map[string]string{
			"LOGIN": c.Login, "SECRET": string(c.Secret), "ROTATED": string(rotated.m.Credential.Secret),
		}),
		testcontainers.WithEntrypoint("sh", "-ec"), testcontainers.WithCmd(setup),
		// Docker 端口映射可能早于证书和认证文件加载，先确认代理已完成初始化。
		testcontainers.WithWaitStrategy(wait.ForAll(
			wait.ForLog("mosquitto version 2.0.22 running"), //nolint:misspell // 官方镜像启动消息
			wait.ForListeningPort("8883/tcp").SkipInternalCheck())))
	port := mappedBroker(t, ctr, "8883/tcp").withTLS(t, item, trust)
	invalid := testAttempt(biz.MQTT, biz.Send)
	_, err := invalid.exchange(t.Context(), port.open(t))
	require.ErrorIs(t, err, errAuth)
	require.False(t, invalid.started.Load())
	noSubscribers := testAttempt(biz.MQTT, biz.Send)
	noSubscribers.m.Credential.Secret = c.Secret
	port.exchange(t, noSubscribers, biz.Confirmed, "NO_SUBSCRIBERS")
	subscriber := port.open(t)
	subscribeMQTT(t, subscriber, c)
	probe := testAttempt(biz.MQTT, biz.ProbeOnly)
	probe.m.Credential = *c
	port.exchange(t, probe, biz.Confirmed, "CONNECTED")
	denied := testAttempt(biz.MQTT, biz.Send)
	denied.m.Credential.Secret, denied.m.Config.Topic = c.Secret, "other"
	port.exchange(t, denied, biz.PolicyBlocked, "MQTT_PERMISSION")
	expired := testAttempt(biz.MQTT, biz.Send)
	expired.m.Credential.Secret = c.Secret
	port.expireBeforeWrite(t, expired)
	duplicate := testAttempt(biz.MQTT, biz.Send)
	duplicate.m, duplicate.allowed = item.m, item.allowed
	for _, a := range []*attempt{item, duplicate} {
		port.exchange(t, a, biz.Confirmed, "QOS1_ACCEPTED")
		receiveMQTT(t, subscriber, item.m)
	}
	require.NoError(t, subscriber.write([]byte{0xe0, 0}))
	// 轮换后仅新登录可投递，旧凭据不得继续触发首写。
	//nolint:misspell // 官方镜像的密码工具与目录名
	const rotate = `mosquitto_passwd -b /mosquitto/config/users "$LOGIN" "$ROTATED"
kill -HUP 1`
	code, _, err := ctr.Exec(t.Context(), []string{"sh", "-ec", rotate})
	require.NoError(t, err)
	require.Zero(t, code)
	require.NoError(t, wait.ForLog("Reloading config").WithStartupTimeout(5*time.Second).WaitUntilReady(t.Context(), ctr))
	stale := testAttempt(biz.MQTT, biz.Send)
	stale.m.Credential.Secret = c.Secret
	_, err = stale.exchange(t.Context(), port.open(t))
	require.ErrorIs(t, err, errAuth)
	require.False(t, stale.started.Load())
	subscriber = port.open(t)
	subscribeMQTT(t, subscriber, &rotated.m.Credential)
	port.loseReply(t, rotated)
	receiveMQTT(t, subscriber, rotated.m)
	require.NoError(t, subscriber.write([]byte{0xe0, 0}))
}
