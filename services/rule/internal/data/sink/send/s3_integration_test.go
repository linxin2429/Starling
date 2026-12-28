//go:build integration

package send

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

type s3Observation struct {
	status  int
	header  http.Header
	body    []byte
	outcome biz.Outcome
}

// SeaweedFS 测试容器的网关只监听明文端口。仅切换传输方案，保留生产请求的 Host、路径和所有签名头。
// 用 egress 将出站限制为本次临时容器地址和端口，禁用代理与重定向。
func roundTripS3(t *testing.T, endpoint *url.URL, r *http.Request) s3Observation {
	t.Helper()
	require.Equal(t, "http", endpoint.Scheme)
	require.NotEmpty(t, endpoint.Port())
	require.Equal(t, endpoint.Host, r.URL.Host)
	db := isolatedDatabase(t, endpoint.Host)
	r.URL.Scheme, r.URL.Host, r.Host = endpoint.Scheme, db.endpoint, endpoint.Host
	resp, err := db.client.Do(r)
	require.NoError(t, err)
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	require.NoError(t, resp.Body.Close())
	require.NoError(t, err)
	return s3Observation{status: resp.StatusCode, header: resp.Header, body: body}
}

func exchangeS3(t *testing.T, endpoint *url.URL, m biz.Material) s3Observation {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	a := testAttempt(biz.S3, m.Purpose)
	a.clock = clock.Real()
	m.PermitUntil = a.clock.Now().Add(15 * time.Second)
	if m.Purpose != biz.Send {
		m.Payload = nil
	}
	*a.m = m
	op, err := operationFor(a.m)
	require.NoError(t, err)
	req, err := a.request(ctx, op)
	require.NoError(t, err)
	require.NoError(t, a.begin(ctx))
	got := roundTripS3(t, endpoint, req)
	got.outcome = classify(&m, got.status, got.header, got.body, a.clock.Now())
	return got
}

// 接收方按固定键约定独立签署只读 GET，不调用被测的路径组装与 HEAD 分类。
func readS3Object(t *testing.T, endpoint *url.URL, m *biz.Material, key string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String()+"/"+m.Config.Bucket+"/"+key, http.NoBody)
	require.NoError(t, err)
	empty := sha256.Sum256(nil)
	hash := hex.EncodeToString(empty[:])
	req.Header.Set("X-Amz-Content-Sha256", hash)
	cred := aws.Credentials{AccessKeyID: m.Credential.Login, SecretAccessKey: string(m.Credential.Secret)}
	require.NoError(t, v4.NewSigner().SignHTTP(ctx, cred, req, hash, "s3", m.Config.Region, time.Now().UTC()))
	stored := roundTripS3(t, endpoint, req)
	require.Equal(t, http.StatusOK, stored.status)
	require.Equal(t, m.Payload, stored.body)
	require.Equal(t, "application/json", stored.header.Get("Content-Type"))
	require.Equal(t, m.ActionID, stored.header.Get("X-Amz-Meta-Message-Id"))
	sum := sha256.Sum256(stored.body)
	require.Equal(t, hex.EncodeToString(sum[:]), stored.header.Get("X-Amz-Meta-Payload-Digest"))
	sig := stored.header.Get("X-Amz-Meta-Signature")
	require.Equal(t, m.Signature, sig)
	require.NoError(t, egress.VerifySignature(sig, m.Credential.SigningKey, stored.body, m.EventTime, 0))
}

func TestS3ConditionalDelivery(t *testing.T) {
	ctx := t.Context()
	store, err := testutil.StartSeaweedFS(ctx, "records")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Terminate(context.WithoutCancel(ctx))) })
	endpoint, err := url.Parse(store.Endpoint)
	require.NoError(t, err)
	item := *testAttempt(biz.S3, biz.Send).m
	item.Config.Host, item.Config.Region = endpoint.Host, "us-east-1"
	item.Credential.Login, item.Credential.Secret = store.AppAccessKey, []byte(store.AppSecretKey)
	shard := sha256.Sum256([]byte(item.ActionID))
	key := "cold/" + strings.ReplaceAll(item.TenantID, "-", "") + "/" + strings.ReplaceAll(item.TargetID, "-", "") +
		"/2026/12/31/12/" + hex.EncodeToString(shard[:1]) + "/" + strings.ReplaceAll(item.ActionID, "-", "") + ".json"

	query := item
	query.Purpose = biz.Query
	missing := exchangeS3(t, endpoint, query)
	require.Equal(t, http.StatusNotFound, missing.status)
	require.Equal(t, biz.Absent, missing.outcome.Kind)
	put := exchangeS3(t, endpoint, item)
	require.Equal(t, http.StatusOK, put.status)
	sum := base64.StdEncoding.EncodeToString(item.Digest[:])
	require.Equal(t, sum, put.header.Get("X-Amz-Checksum-Sha256"))
	require.Equal(t, biz.Confirmed, put.outcome.Kind)
	require.Equal(t, "OBJECT_VERIFIED", put.outcome.Reason)
	require.Equal(t, sha256.Sum256([]byte(sum+"."+put.header.Get("X-Amz-Version-Id"))), put.outcome.Evidence)
	readS3Object(t, endpoint, &item, key)
	probe := item
	probe.Purpose, probe.Config.ProbeKey = biz.ProbeOnly, key
	got := exchangeS3(t, endpoint, probe)
	require.Equal(t, biz.Confirmed, got.outcome.Kind)
	require.Equal(t, "OBJECT_VISIBLE", got.outcome.Reason)
	duplicate := exchangeS3(t, endpoint, item)
	require.Equal(t, http.StatusPreconditionFailed, duplicate.status)
	require.Equal(t, biz.Ambiguous, duplicate.outcome.Kind)
	require.Equal(t, "CONDITION_FAILED", duplicate.outcome.Reason)
	head := exchangeS3(t, endpoint, query)
	require.Equal(t, http.StatusOK, head.status)
	require.Equal(t, sum, head.header.Get("X-Amz-Checksum-Sha256"))
	require.Equal(t, biz.Confirmed, head.outcome.Kind)
	require.Equal(t, put.outcome.Evidence, head.outcome.Evidence)

	// 同键异值拒绝覆盖。收到 412 后按同键查证，必须发现摘要冲突，不能把旧对象算作新内容。
	different := item
	different.Payload = []byte(`{"value":19.2}`)
	different.Digest = sha256.Sum256(different.Payload)
	different.Signature = egress.Sign(item.Credential.SigningKey, item.EventTime, different.Payload)
	conflict := exchangeS3(t, endpoint, different)
	require.Equal(t, http.StatusPreconditionFailed, conflict.status)
	require.Equal(t, biz.Ambiguous, conflict.outcome.Kind)
	different.Purpose = biz.Query
	checked := exchangeS3(t, endpoint, different)
	require.Equal(t, biz.Conflict, checked.outcome.Kind)
	require.Equal(t, "CHECKSUM_MISMATCH", checked.outcome.Reason)
	query.Size++
	sizeMismatch := exchangeS3(t, endpoint, query)
	require.Equal(t, biz.Conflict, sizeMismatch.outcome.Kind)
	require.Equal(t, "OBJECT_MISMATCH", sizeMismatch.outcome.Reason)
	readS3Object(t, endpoint, &item, key)

	// 无效 SigV4 和错误校验和均须在持久化前被拒绝。
	invalid := item
	invalid.ActionID = idgen.NewString()
	invalid.Credential.Secret = []byte(rand.Text())
	denied := exchangeS3(t, endpoint, invalid)
	require.Equal(t, http.StatusForbidden, denied.status)
	require.Equal(t, biz.PolicyBlocked, denied.outcome.Kind)
	invalid.Credential = item.Credential
	invalid.Digest[0] ^= 255
	badChecksum := exchangeS3(t, endpoint, invalid)
	require.Equal(t, http.StatusBadRequest, badChecksum.status)
	require.Equal(t, biz.Rejected, badChecksum.outcome.Kind)
	invalid.Purpose = biz.Query
	require.Equal(t, biz.Absent, exchangeS3(t, endpoint, invalid).outcome.Kind)
}
