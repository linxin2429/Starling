//go:build integration

package oss_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/oss"
)

// proxiedBucket 保留签名时的 Host，模拟对外预签名入口与存储内网地址不同的部署。
func proxiedBucket(t *testing.T) *oss.Bucket {
	t.Helper()
	upstream, err := url.Parse(swfs.Endpoint)
	require.NoError(t, err)
	server := httptest.NewServer(&httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) {
		r.SetURL(upstream)
		r.Out.Host = r.In.Host
	}})
	t.Cleanup(server.Close)
	cfg := oss.DefaultConfig()
	cfg.Endpoint, cfg.PublicEndpoint = swfs.Endpoint, server.URL
	cfg.AccessKey, cfg.SecretKey = swfs.AppAccessKey, swfs.AppSecretKey
	client, err := oss.Open(cfg, oss.Deps{})
	require.NoError(t, err)
	b, err := client.Bucket(testBucket)
	require.NoError(t, err)
	return b
}

func fileOptions(body []byte) oss.PutURLOptions {
	digest := sha256.Sum256(body)
	return oss.PutURLOptions{
		ContentLength: int64(len(body)), ContentType: "application/octet-stream",
		SHA256: hex.EncodeToString(digest[:]), Expires: time.Minute,
	}
}

func TestDeviceUploadChecksum(t *testing.T) {
	t.Parallel()
	direct, _ := newBucket(t)
	for _, tc := range []struct {
		name string
		b    *oss.Bucket
	}{
		{"直连", direct}, {"反向代理", proxiedBucket(t)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			body, changed := []byte("123456789"), []byte("123456788")
			key := newKey(t, idgen.New(), "upload")
			opts := fileOptions(body)
			p, err := tc.b.PresignPut(ctx, key, opts)
			require.NoError(t, err)
			const header = "X-Amz-Checksum-Sha256"
			require.NotEmpty(t, p.Headers[header])
			for _, invalid := range []struct {
				body    []byte
				headers map[string]string
				code    int
			}{
				{changed, nil, http.StatusBadRequest},
				{body, map[string]string{header: ""}, http.StatusForbidden},
				{body, map[string]string{header: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}, http.StatusForbidden},
			} {
				require.Equal(t, invalid.code, send(ctx, t, p, invalid.body, invalid.headers))
				_, err := tc.b.Head(ctx, key)
				require.ErrorIs(t, err, oss.ErrNotFound)
			}

			require.Equal(t, http.StatusOK, send(ctx, t, p, body, nil))
			require.Equal(t, http.StatusBadRequest, send(ctx, t, p, changed, nil))
			info, err := tc.b.Head(ctx, key)
			require.NoError(t, err)
			require.Equal(t, opts.ContentLength, info.Size)
			require.Equal(t, opts.SHA256, info.SHA256)
			got, err := tc.b.Get(ctx, key, info.Size)
			require.NoError(t, err)
			require.Equal(t, body, got)
		})
	}
}

func TestDeviceDownloadHeaders(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	b := proxiedBucket(t)
	key := newKey(t, idgen.New(), "download")
	content := []byte("device log")
	require.NoError(t, b.Put(ctx, key, content, "text/plain"))
	info, err := b.Head(ctx, key)
	require.NoError(t, err)
	assert.Empty(t, info.SHA256, "没有上传摘要时保持为空，不能使用 ETag")

	opts := oss.GetURLOptions{
		Expires: time.Minute, ContentType: "application/octet-stream",
		ContentDisposition: "attachment; filename*=UTF-8''%E6%97%A5%E5%BF%97.txt",
	}
	p, err := b.PresignGetWithOptions(ctx, key, opts)
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(ctx, p.Method, p.URL, http.NoBody)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	got, err := io.ReadAll(resp.Body)
	require.NoError(t, resp.Body.Close())
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, content, got)
	assert.Equal(t, opts.ContentType, resp.Header.Get("Content-Type"))
	assert.Equal(t, opts.ContentDisposition, resp.Header.Get("Content-Disposition"))

	for k, v := range map[string]string{"response-content-disposition": "inline", "response-content-type": "text/html"} {
		u := req.URL.Clone()
		q := u.Query()
		q.Set(k, v)
		u.RawQuery = q.Encode()
		tampered := p
		tampered.URL = u.String()
		require.Equal(t, http.StatusForbidden, send(ctx, t, tampered, nil, nil))
	}
	info, err = b.Head(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, "text/plain", info.ContentType, "响应头覆盖不修改对象")
}

func TestDeviceGetRange(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	b, _ := newBucket(t)
	key := newKey(t, idgen.New(), "firmware")
	body := bytes.Repeat([]byte("123456789"), 8192)
	require.NoError(t, b.Put(ctx, key, body, "application/octet-stream"))
	length := int64(len(body))
	for _, tc := range []struct{ offset, size int64 }{
		{0, 1}, {0, length}, {100, 256}, {length - 32, 32},
	} {
		got, err := b.GetRange(ctx, key, tc.offset, tc.size)
		require.NoError(t, err)
		assert.Equal(t, body[tc.offset:tc.offset+tc.size], got)
	}
	_, err := b.GetRange(ctx, key, length-32, 33)
	require.Error(t, err)
	_, err = b.GetRange(ctx, key, length, 1)
	require.Error(t, err)
}

// 上传先提交请求头，直到预签名到期后才提交剩余内容。测试依赖真实 SeaweedFS 的验签时钟。
type delayedUpload struct {
	done    <-chan struct{}
	body    *bytes.Reader
	expires time.Time
}

func (d *delayedUpload) Read(p []byte) (int, error) {
	if d.body.Len() == int(d.body.Size()) {
		return d.body.Read(p[:min(1, len(p))])
	}
	if wait := clock.Real().Until(d.expires); wait > 0 {
		select {
		case <-clock.Real().After(wait):
		case <-d.done:
			return 0, context.Canceled
		}
	}
	return d.body.Read(p)
}

func TestDeviceUploadCompletesAfterExpiry(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	b, _ := newBucket(t)
	body := []byte("123456789")
	key := newKey(t, idgen.New(), "late-upload")
	opts := fileOptions(body)
	opts.Expires = 3 * time.Second
	p, err := b.PresignPut(ctx, key, opts)
	require.NoError(t, err)
	reader := &delayedUpload{ctx.Done(), bytes.NewReader(body), p.Expires}
	req, err := http.NewRequestWithContext(ctx, p.Method, p.URL, reader)
	require.NoError(t, err)
	req.ContentLength = opts.ContentLength
	for k, v := range p.Headers {
		req.Header.Set(k, v)
	}
	req.Header.Set("Expect", "100-continue")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.False(t, clock.Real().Now().Before(p.Expires))
	info, err := b.Head(ctx, key)
	require.NoError(t, err)
	require.Equal(t, opts.SHA256, info.SHA256)
}
