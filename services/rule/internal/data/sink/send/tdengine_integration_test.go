//go:build integration

package send

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// 这组接收端只用本次 testcontainers 映射的私网或回环地址。禁止读取部署配置、环境代理和重定向。
type sinkDatabase struct {
	endpoint string
	client   *egress.Client
}

func isolatedDatabase(t *testing.T, endpoint string) sinkDatabase {
	t.Helper()
	host, port, err := net.SplitHostPort(endpoint)
	require.NoError(t, err)
	if host == "localhost" {
		host = "127.0.0.1"
	}
	addr, err := netip.ParseAddrPort(net.JoinHostPort(host, port))
	require.NoError(t, err)
	require.True(t, addr.Addr().IsLoopback() || addr.Addr().IsPrivate())
	require.NotZero(t, addr.Port())
	cfg := egress.DefaultConfig()
	cfg.ProxyURL, cfg.MaxRedirects = "", 0
	cfg.Policy = egress.PolicyConfig{
		AllowCIDRs: []string{addr.Addr().String()}, AllowedPorts: []int{int(addr.Port())},
	}
	c, err := egress.NewClient(cfg)
	require.NoError(t, err)
	t.Cleanup(c.CloseIdleConnections)
	return sinkDatabase{endpoint: addr.String(), client: c}
}

func startDatabase(t *testing.T, image, port string, options ...testcontainers.ContainerCustomizer) sinkDatabase {
	t.Helper()
	c := startBroker(t, image, []string{port}, options...)
	target := mappedBroker(t, c, port)
	return sinkDatabase{endpoint: target.addr, client: target.client}
}

// 每次重新取得首写许可。查证不携带可重发的原文，沿用原业务键、摘要和冻结的写入时间。
func databaseAttempt(m *biz.Material, purpose string) *attempt {
	a := testAttempt(m.Config.Protocol, purpose)
	material := *m
	material.Purpose = purpose
	if purpose != biz.Send {
		material.Payload = nil
	}
	a.m = &material
	a.allowed = func(tenant string) bool { return tenant == m.TenantID }
	return a
}

// 构造阶段完全复用适配器的线上字节、签名与认证。仅在测试传输边界把 HTTPS 地址绑定到临时容器的 HTTP 端口。
func (d sinkDatabase) request(t *testing.T, a *attempt, op operation) *http.Request {
	t.Helper()
	r, err := a.request(t.Context(), op)
	require.NoError(t, err)
	require.Equal(t, "https", r.URL.Scheme)
	require.Equal(t, a.m.Config.Host, r.URL.Host)
	r.URL.Scheme, r.URL.Host, r.Host = "http", d.endpoint, d.endpoint
	return r
}

func (d sinkDatabase) exchange(t *testing.T, a *attempt, op operation) *egress.Response {
	t.Helper()
	r := d.request(t, a, op)
	require.NoError(t, a.begin(t.Context()))
	res, err := d.client.Do(r)
	require.NoError(t, err)
	data, err := io.ReadAll(res.Body)
	require.NoError(t, errors.Join(err, res.Body.Close()))
	return &egress.Response{StatusCode: res.StatusCode, Header: res.Header, Body: data}
}

func (d sinkDatabase) deliver(t *testing.T, m *biz.Material, purpose string) biz.Outcome {
	t.Helper()
	a := databaseAttempt(m, purpose)
	op, err := operationFor(a.m)
	require.NoError(t, err)
	r := d.exchange(t, a, op)
	return classify(a.m, r.StatusCode, r.Header, r.Body, a.clock.Now())
}

// 在真实接收端开始回包时关闭连接。调用者没有完整 HTTP 状态或正文，必须把已写结果交给查证。
func (d sinkDatabase) loseReply(t *testing.T, m *biz.Material) {
	t.Helper()
	a := databaseAttempt(m, biz.Send)
	op, err := operationFor(a.m)
	require.NoError(t, err)
	r := d.request(t, a, op)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	raw, err := d.client.Dialer().DialContext(ctx, "tcp", d.endpoint)
	require.NoError(t, err)
	t.Cleanup(func() { _ = raw.Close() })
	deadline, ok := ctx.Deadline()
	require.True(t, ok)
	require.NoError(t, raw.SetDeadline(deadline))
	c := egress.GuardWrites(raw, func() error { return a.begin(ctx) })
	require.NoError(t, r.Write(c))
	var b [1]byte
	_, err = io.ReadFull(c, b[:])
	require.NoError(t, err)
	require.NoError(t, c.Close())
	_, err = c.Read(b[:])
	require.ErrorIs(t, err, net.ErrClosed)
	require.Equal(t, biz.Ambiguous, a.failure(err).Kind)
}

func checkSinkDocument(t *testing.T, m *biz.Material, got document) {
	t.Helper()
	require.Equal(t, m.TargetID, got.Target)
	require.Equal(t, m.ActionID, got.ID)
	require.Equal(t, hex.EncodeToString(m.Digest[:]), got.Digest)
	require.Equal(t, m.Payload, got.Payload)
	require.Equal(t, m.Signature, got.Signature)
	require.Equal(t, m.EventTime.UnixMilli(), got.EventMillis)
}

func (d sinkDatabase) tdSQL(t *testing.T, m *biz.Material, sql string) tdResponse {
	t.Helper()
	r := d.exchange(t, databaseAttempt(m, biz.Send), operation{http.MethodPost, "/rest/sql", "text/plain", []byte(sql)})
	require.Equal(t, http.StatusOK, r.StatusCode)
	var out tdResponse
	require.NoError(t, json.Unmarshal(r.Body, &out))
	require.NotNil(t, out.Code)
	require.Zero(t, *out.Code, "%s", r.Body)
	return out
}

func TestTDengineCompositeKey(t *testing.T) {
	td, err := testutil.StartTDengine(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, td.Terminate(context.Background())) })
	d := isolatedDatabase(t, td.Endpoint)
	m := testAttempt(biz.TDengine, biz.Send).m
	m.Credential.Login, m.Credential.Secret = testutil.TDengineUser, []byte(testutil.TDenginePassword)
	m.EventTime = clock.Real().Now().UTC().Truncate(time.Millisecond)
	// 按允许的最大业务体积写入。32 KiB 二进制经过 Base64 编码需要 43692 字节。
	m.Payload = []byte(`{"value":"` + strings.Repeat("a", biz.MaxPayload-len(`{"value":""}`)) + `"}`)
	m.Size, m.Digest = biz.MaxPayload, sha256.Sum256(m.Payload)
	m.Signature = egress.Sign(m.Credential.SigningKey, m.EventTime, m.Payload)
	require.Len(t, m.Payload, biz.MaxPayload)
	d.tdSQL(t, m, "CREATE DATABASE archive VGROUPS 1 PRECISION 'ms'")
	d.tdSQL(t, m, `CREATE STABLE archive.events (
		ts TIMESTAMP, message_id VARCHAR(32) PRIMARY KEY, payload_digest VARCHAR(64),
		payload VARCHAR(45000), signature VARCHAR(256)) TAGS (site INT)`)
	d.tdSQL(t, m, "CREATE TABLE archive.daily USING archive.events TAGS (7)")
	d.tdSQL(t, m, `CREATE TABLE archive.unkeyed (
		ts TIMESTAMP, message_id VARCHAR(32), payload_digest VARCHAR(64), payload VARCHAR(45000), signature VARCHAR(256))`)
	d.tdSQL(t, m, `CREATE TABLE archive.narrow (
		ts TIMESTAMP, message_id VARCHAR(32) PRIMARY KEY, payload_digest VARCHAR(64),
		payload VARCHAR(32768),signature VARCHAR(256))`)
	schema := d.tdSQL(t, m, "DESCRIBE archive.daily")
	require.Len(t, schema.Data, 6)
	require.Equal(t, `"TAG"`, string(schema.Data[5][3]))
	require.Equal(t, `"VARCHAR"`, string(schema.Data[1][1]))
	require.Equal(t, "32", string(schema.Data[1][2]))
	require.Equal(t, `"COMPOSITE KEY"`, string(schema.Data[1][3]))
	require.Equal(t, "45000", string(schema.Data[3][2]))
	require.Equal(t, biz.Confirmed, d.deliver(t, m, biz.ProbeOnly).Kind)
	bad := *m
	bad.Config.Table = "unkeyed"
	require.Equal(t, biz.Rejected, d.deliver(t, &bad, biz.ProbeOnly).Kind)
	bad.Config.Table = "narrow"
	require.Equal(t, biz.Rejected, d.deliver(t, &bad, biz.ProbeOnly).Kind)
	require.Equal(t, biz.Absent, d.deliver(t, m, biz.Query).Kind)
	require.Equal(t, biz.Confirmed, d.deliver(t, m, biz.Send).Kind)
	require.Equal(t, biz.Confirmed, d.deliver(t, m, biz.Send).Kind)
	require.Equal(t, biz.Confirmed, d.deliver(t, m, biz.Query).Kind)
	different := *m
	different.Digest[0] ^= 1
	require.Equal(t, biz.Conflict, d.deliver(t, &different, biz.Query).Kind)
	second := *m
	second.ActionID = idgen.NewString()
	d.loseReply(t, &second)
	require.Equal(t, biz.Confirmed, d.deliver(t, &second, biz.Query).Kind)
	d.checkTDengine(t, m, &second)
}

func (d sinkDatabase) checkTDengine(t *testing.T, m, second *biz.Material) {
	t.Helper()
	data := d.tdSQL(t, m, `SELECT CAST(ts AS BIGINT), message_id, payload_digest, payload, signature
		FROM archive.daily LIMIT 3`)
	require.Len(t, data.Data, 2)
	ids := make([]string, 0, len(data.Data))
	for _, row := range data.Data {
		require.Len(t, row, 5)
		var at int64
		require.NoError(t, json.Unmarshal(row[0], &at))
		require.Equal(t, m.EventTime.UnixMilli(), at)
		var values [4]string
		for i := range values {
			require.NoError(t, json.Unmarshal(row[i+1], &values[i]))
		}
		ids = append(ids, values[0])
		require.Equal(t, hex.EncodeToString(m.Digest[:]), values[1])
		require.Equal(t, base64.StdEncoding.EncodeToString(m.Payload), values[2])
		require.Equal(t, base64.StdEncoding.EncodeToString([]byte(m.Signature)), values[3])
	}
	require.ElementsMatch(t, []string{compact(m.ActionID), compact(second.ActionID)}, ids)
}
