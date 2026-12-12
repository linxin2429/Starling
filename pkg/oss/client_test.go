package oss

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// fakeS3 是按对象键名返回固定响应的 S3 替身，记录收到的请求（方法 + 路径 + 查询）。
type fakeS3 struct {
	mu       sync.Mutex
	requests []string
	bodies   map[string][]byte
}

const notFoundXML = `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>x</Message></Error>`

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	f.requests = append(f.requests, r.Method+" "+r.URL.Path+"?"+r.URL.RawQuery)
	if f.bodies == nil {
		f.bodies = map[string][]byte{}
	}
	f.bodies[r.URL.Path] = body
	f.mu.Unlock()
	q := r.URL.Query()
	name := r.URL.Path[strings.LastIndexByte(r.URL.Path, '/')+1:]
	switch {
	case name == "unavailable":
		w.WriteHeader(http.StatusServiceUnavailable)
	case name == "missing" || q.Get("uploadId") == "gone":
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusNotFound)
		if r.Method != http.MethodHead {
			code := "NoSuchKey"
			if q.Has("uploadId") {
				code = "NoSuchUpload"
			}
			_, _ = fmt.Fprintf(w, notFoundXML, code)
		}
	case r.Method == http.MethodPost && q.Has("uploads"):
		_, _ = io.WriteString(w, `<InitiateMultipartUploadResult><UploadId>`+name+`-upload</UploadId></InitiateMultipartUploadResult>`)
	case r.Method == http.MethodPost && q.Has("uploadId"):
		_, _ = io.WriteString(w, `<CompleteMultipartUploadResult><ETag>"done"</ETag></CompleteMultipartUploadResult>`)
	default:
		f.object(w, r, name)
	}
}

// object 处理普通对象请求。
func (f *fakeS3) object(w http.ResponseWriter, r *http.Request, name string) {
	switch r.Method {
	case http.MethodHead, http.MethodGet:
		content := []byte("0123456789")
		w.Header().Set("Content-Type", "text/csv")
		w.Header().Set("ETag", `"etag"`)
		w.Header().Set("Last-Modified", "Fri, 11 Dec 2026 08:00:00 GMT")
		w.Header().Set("X-Amz-Meta-Creator", "user:alice")
		if name == "chunked" {
			// 不带 Content-Length：分块传输
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(content)
			w.(http.Flusher).Flush()
			_, _ = w.Write(content)
			return
		}
		w.Header().Set("Content-Length", fmt.Sprint(len(content)))
		if r.Method == http.MethodGet {
			_, _ = w.Write(content)
		}
	case http.MethodPut:
		w.Header().Set("ETag", `"part-etag"`)
	case http.MethodDelete:
		w.WriteHeader(http.StatusNoContent)
	}
}

func (f *fakeS3) last() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests[len(f.requests)-1]
}

func newTestBucket(t *testing.T, clk clock.Clock, reg prometheus.Registerer) (*Bucket, *fakeS3) {
	t.Helper()
	fake := &fakeS3{}
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	cfg := validConfig()
	cfg.Endpoint = srv.URL
	cfg.PublicEndpoint = "https://s3.example.com"
	cfg.MaxAttempts = 1
	c, err := Open(cfg, Deps{Registerer: reg, Clock: clk})
	require.NoError(t, err)
	b, err := c.Bucket("iot-exports")
	require.NoError(t, err)
	return b, fake
}

func mustKey(t *testing.T, name string) Key {
	t.Helper()
	k, err := TenantKey(testTenant, "device", name)
	require.NoError(t, err)
	return k
}

func TestOpen(t *testing.T) {
	t.Parallel()
	_, err := Open(Config{}, Deps{})
	require.Error(t, err)

	reg := prometheus.NewRegistry()
	_, err = Open(validConfig(), Deps{Registerer: reg})
	require.NoError(t, err)
	_, err = Open(validConfig(), Deps{Registerer: reg})
	require.ErrorContains(t, err, "指标已注册")

	c, err := Open(validConfig(), Deps{})
	require.NoError(t, err)
	for _, name := range []string{"iot-exports", "a.b-c", "abc"} {
		b, err := c.Bucket(name)
		require.NoError(t, err)
		assert.Equal(t, name, b.Name())
	}
	for _, name := range []string{"", "ab", "Upper", "-abc", "abc-", "a_b", strings.Repeat("a", 64)} {
		_, err := c.Bucket(name)
		assert.Error(t, err, name)
	}
}

func TestObjectOperations(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	reg := prometheus.NewRegistry()
	b, fake := newTestBucket(t, nil, reg)
	key := mustKey(t, "a.csv")

	info, err := b.Head(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, ObjectInfo{
		Size: 10, ContentType: "text/csv", ETag: `"etag"`,
		LastModified: time.Date(2026, 12, 11, 8, 0, 0, 0, time.UTC),
		Metadata:     map[string]string{"creator": "user:alice"},
	}, info)
	assert.Equal(t, "HEAD /iot-exports/"+key.String()+"?", fake.last(), "路径寻址")

	data, err := b.Get(ctx, key, 10)
	require.NoError(t, err)
	assert.Equal(t, "0123456789", string(data))
	_, err = b.Get(ctx, key, 9)
	require.ErrorIs(t, err, ErrTooLarge, "Content-Length 超过上限")
	assert.Equal(t, "9", errorx.From(err).Metadata()["limit_bytes"])
	_, err = b.Get(ctx, mustKey(t, "chunked"), 15)
	require.ErrorIs(t, err, ErrTooLarge, "没有 Content-Length 时按实际读取的字节判定")
	data, err = b.Get(ctx, mustKey(t, "chunked"), 20)
	require.NoError(t, err)
	assert.Len(t, data, 20)
	data, err = b.Get(ctx, mustKey(t, "chunked"), math.MaxInt64)
	require.NoError(t, err)
	assert.Len(t, data, 20, "上限为 MaxInt64 时不溢出，内容完整")
	_, err = b.Get(ctx, key, 0)
	require.Error(t, err)

	require.NoError(t, b.Put(ctx, key, []byte("hello"), "text/csv"))
	assert.Equal(t, []byte("hello"), fake.bodies["/iot-exports/"+key.String()])
	require.NoError(t, b.Put(ctx, key, nil, ""))
	require.NoError(t, b.Delete(ctx, key))
	assert.Equal(t, "DELETE /iot-exports/"+key.String()+"?x-id=DeleteObject", fake.last())

	_, err = b.Head(ctx, mustKey(t, "missing"))
	require.ErrorIs(t, err, ErrNotFound)
	_, err = b.Get(ctx, mustKey(t, "missing"), 10)
	require.ErrorIs(t, err, ErrNotFound)
	err = b.Put(ctx, mustKey(t, "unavailable"), []byte("x"), "")
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))

	// 未经租户校验构造的键一律拒绝
	_, err = b.Head(ctx, Key{})
	require.Error(t, err)
	_, err = b.Get(ctx, Key{}, 1)
	require.Error(t, err)
	require.Error(t, b.Put(ctx, Key{}, nil, ""))
	require.Error(t, b.Delete(ctx, Key{}))

	assert.InDelta(t, 1, testutil.ToFloat64(b.c.metrics.requests.WithLabelValues("head", "ok")), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(b.c.metrics.requests.WithLabelValues("head", "not_found")), 0)
	assert.InDelta(t, 2, testutil.ToFloat64(b.c.metrics.requests.WithLabelValues("put", "error")), 0,
		"存储不可用与零值键各一次")
	assert.Equal(t, 4, testutil.CollectAndCount(b.c.metrics.duration), "head、get、put、delete 各一个耗时序列")
}

func TestMultipart(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	b, fake := newTestBucket(t, nil, nil)
	key := mustKey(t, "export.csv")

	uploadID, err := b.CreateMultipartUpload(ctx, key, "text/csv")
	require.NoError(t, err)
	assert.Equal(t, "export.csv-upload", uploadID)
	_, err = b.CreateMultipartUpload(ctx, key, "")
	require.NoError(t, err)

	p, err := b.UploadPart(ctx, key, uploadID, 3, []byte("part"))
	require.NoError(t, err)
	assert.Equal(t, Part{Number: 3, ETag: `"part-etag"`}, p)
	assert.Contains(t, fake.last(), "partNumber=3")

	// Part 是检查点的持久化格式：JSON 往返后不变，ETag 的引号原样保留
	raw, err := json.Marshal(p)
	require.NoError(t, err)
	assert.JSONEq(t, `{"number":3,"etag":"\"part-etag\""}`, string(raw))
	var restored Part
	require.NoError(t, json.Unmarshal(raw, &restored))
	assert.Equal(t, p, restored)

	require.NoError(t, b.CompleteMultipartUpload(ctx, key, uploadID, []Part{{1, `"a"`}, {3, `"b"`}}))
	require.NoError(t, b.AbortMultipartUpload(ctx, key, uploadID))
	assert.Equal(t, "DELETE /iot-exports/"+key.String()+"?uploadId="+uploadID+"&x-id=AbortMultipartUpload", fake.last())

	_, err = b.UploadPart(ctx, key, "gone", 1, nil)
	require.ErrorIs(t, err, ErrNotFound)
	require.ErrorIs(t, b.AbortMultipartUpload(ctx, key, "gone"), ErrNotFound)
	_, err = b.CreateMultipartUpload(ctx, mustKey(t, "unavailable"), "")
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))

	invalid := []struct {
		name string
		call func() error
	}{
		{"create 零值键", func() error { _, err := b.CreateMultipartUpload(ctx, Key{}, ""); return err }},
		{"part 零值键", func() error { _, err := b.UploadPart(ctx, Key{}, uploadID, 1, nil); return err }},
		{"part 空 upload_id", func() error { _, err := b.UploadPart(ctx, key, "", 1, nil); return err }},
		{"part 分片号 0", func() error { _, err := b.UploadPart(ctx, key, uploadID, 0, nil); return err }},
		{"part 分片号过大", func() error { _, err := b.UploadPart(ctx, key, uploadID, 10001, nil); return err }},
		{"complete 空列表", func() error { return b.CompleteMultipartUpload(ctx, key, uploadID, nil) }},
		{"complete 乱序", func() error {
			return b.CompleteMultipartUpload(ctx, key, uploadID, []Part{{2, `"a"`}, {1, `"b"`}})
		}},
		{"complete 重复", func() error {
			return b.CompleteMultipartUpload(ctx, key, uploadID, []Part{{1, `"a"`}, {1, `"b"`}})
		}},
		{"complete 缺 ETag", func() error { return b.CompleteMultipartUpload(ctx, key, uploadID, []Part{{1, ""}}) }},
		{"complete 空 upload_id", func() error { return b.CompleteMultipartUpload(ctx, key, "", []Part{{1, `"a"`}}) }},
		{"abort 空 upload_id", func() error { return b.AbortMultipartUpload(ctx, key, "") }},
	}
	for _, tt := range invalid {
		assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(tt.call()), tt.name)
	}
}

func TestPresign(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	// 带亚秒部分：X-Amz-Date 只精确到秒，返回的过期时间必须与 URL 实际失效的时间一致
	clk := clock.NewFake(time.Date(2026, 12, 11, 8, 0, 0, 700_000_000, time.UTC))
	b, fake := newTestBucket(t, clk, nil)
	urlExpiry := func(t *testing.T, raw string) time.Time {
		t.Helper()
		u, err := url.Parse(raw)
		require.NoError(t, err)
		signedAt, err := time.Parse("20060102T150405Z", u.Query().Get("X-Amz-Date"))
		require.NoError(t, err)
		secs, err := strconv.Atoi(u.Query().Get("X-Amz-Expires"))
		require.NoError(t, err)
		return signedAt.Add(time.Duration(secs) * time.Second)
	}
	key := mustKey(t, "upload.csv")

	p, err := b.PresignPut(ctx, key, PutURLOptions{
		ContentLength: 42, ContentType: "text/csv",
		Metadata: map[string]string{"creator": "user:alice"}, Expires: 15 * time.Minute,
	})
	require.NoError(t, err)
	assert.Equal(t, http.MethodPut, p.Method)
	assert.Equal(t, map[string]string{
		"Content-Length": "42", "Content-Type": "text/csv", "X-Amz-Meta-Creator": "user:alice",
	}, p.Headers)
	assert.Equal(t, time.Date(2026, 12, 11, 8, 15, 0, 0, time.UTC), p.Expires)
	assert.Equal(t, urlExpiry(t, p.URL), p.Expires, "过期时间等于 X-Amz-Date 加 X-Amz-Expires")
	u, err := url.Parse(p.URL)
	require.NoError(t, err)
	assert.Equal(t, "s3.example.com", u.Host, "预签名使用对外端点")
	assert.Equal(t, "/iot-exports/"+key.String(), u.Path)
	q := u.Query()
	assert.Equal(t, "content-length;content-type;host;x-amz-meta-creator", q.Get("X-Amz-SignedHeaders"),
		"长度、类型与签发者都签入 URL")
	assert.Equal(t, "20261211T080000Z", q.Get("X-Amz-Date"), "签名时间取注入的时钟")
	assert.Equal(t, "900", q.Get("X-Amz-Expires"))
	assert.Empty(t, fake.requests, "预签名不访问存储")

	g, err := b.PresignGet(ctx, key, time.Minute)
	require.NoError(t, err)
	assert.Equal(t, http.MethodGet, g.Method)
	assert.Empty(t, g.Headers)
	assert.Equal(t, urlExpiry(t, g.URL), g.Expires)
	assert.Equal(t, time.Date(2026, 12, 11, 8, 1, 0, 0, time.UTC), g.Expires)

	// 预签名 URL 不进入日志与 %v 输出（LOG-50）
	var buf bytes.Buffer
	slog.New(slog.NewJSONHandler(&buf, nil)).Info("x", "req", p)
	assert.NotContains(t, buf.String(), "X-Amz-Signature")
	assert.NotContains(t, buf.String(), "upload.csv")
	assert.Equal(t, "PUT [REDACTED] expires 2026-12-11T08:15:00Z", p.String(), "fmt 输出不含 URL")
}

func TestPresignInvalid(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	b, _ := newTestBucket(t, nil, nil)
	key := mustKey(t, "upload.csv")
	valid := func() PutURLOptions {
		return PutURLOptions{
			ContentLength: 1, ContentType: "text/csv", Expires: time.Minute,
			Metadata: map[string]string{"creator": "user:a"},
		}
	}
	tests := []struct {
		name   string
		mutate func(*PutURLOptions)
	}{
		{"长度为 0", func(o *PutURLOptions) { o.ContentLength = 0 }},
		{"缺少类型", func(o *PutURLOptions) { o.ContentType = "" }},
		{"类型含控制字符", func(o *PutURLOptions) { o.ContentType = "text/csv\n" }},
		{"有效期为 0", func(o *PutURLOptions) { o.Expires = 0 }},
		{"有效期超过 7 天", func(o *PutURLOptions) { o.Expires = MaxPresignExpires + time.Second }},
		{"元数据键大写", func(o *PutURLOptions) { o.Metadata = map[string]string{"Creator": "a"} }},
		{"元数据键以连字符开头", func(o *PutURLOptions) { o.Metadata = map[string]string{"-a": "a"} }},
		{"元数据键为空", func(o *PutURLOptions) { o.Metadata = map[string]string{"": "a"} }},
		{"元数据键过长", func(o *PutURLOptions) { o.Metadata = map[string]string{strings.Repeat("a", 65): "a"} }},
		{"元数据值为空", func(o *PutURLOptions) { o.Metadata = map[string]string{"a": ""} }},
		{"元数据值首尾空格", func(o *PutURLOptions) { o.Metadata = map[string]string{"a": " x"} }},
		{"元数据值非 ASCII", func(o *PutURLOptions) { o.Metadata = map[string]string{"a": "张三"} }},
		{"元数据值过长", func(o *PutURLOptions) { o.Metadata = map[string]string{"a": strings.Repeat("x", 257)} }},
		{"元数据过多", func(o *PutURLOptions) {
			o.Metadata = map[string]string{}
			for i := range 9 {
				o.Metadata[fmt.Sprint("k", i)] = "v"
			}
		}},
		{"元数据总量过大", func(o *PutURLOptions) {
			o.Metadata = map[string]string{}
			for i := range 8 {
				o.Metadata[fmt.Sprint("k", i)] = strings.Repeat("v", 256)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			o := valid()
			tt.mutate(&o)
			_, err := b.PresignPut(ctx, key, o)
			assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
		})
	}
	_, err := b.PresignPut(ctx, key, valid())
	require.NoError(t, err)
	_, err = b.PresignPut(ctx, Key{}, valid())
	require.Error(t, err)
	_, err = b.PresignGet(ctx, Key{}, time.Minute)
	require.Error(t, err)
	_, err = b.PresignGet(ctx, key, 0)
	require.Error(t, err)
}

func TestChecker(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	b, fake := newTestBucket(t, nil, prometheus.NewRegistry())
	ck := b.Checker()
	assert.Equal(t, "s3:iot-exports", ck.Name())
	require.NoError(t, ck.Check(ctx))
	assert.Equal(t, "HEAD /iot-exports?", fake.last())

	// bucket 不存在（HEAD 只有 404）是部署问题：INTERNAL，计入 result="error"
	missing, err := b.c.Bucket("missing")
	require.NoError(t, err)
	err = missing.Checker().Check(ctx)
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
	require.NotErrorIs(t, err, ErrNotFound)
	assert.InDelta(t, 1, testutil.ToFloat64(b.c.metrics.requests.WithLabelValues("head_bucket", "error")), 0)
	assert.InDelta(t, 0, testutil.ToFloat64(b.c.metrics.requests.WithLabelValues("head_bucket", "not_found")), 0)

	cfg := validConfig()
	cfg.Endpoint = "http://127.0.0.1:1" // 拒绝连接
	cfg.MaxAttempts = 1
	c, err := Open(cfg, Deps{})
	require.NoError(t, err)
	down, err := c.Bucket("iot-exports")
	require.NoError(t, err)
	err = down.Checker().Check(ctx)
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
	assert.NotContains(t, err.Error(), "127.0.0.1:1/iot-exports", "错误文本不含请求 URL")

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	assert.Equal(t, errorx.CodeCanceled, errorx.CodeOf(b.Checker().Check(canceled)))
}
