package oss

import (
	"encoding/base64"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// 设备协议 §7.5 的上传样例，内容为 123456789。
const (
	fileDigest   = "15e2b0d3c33891ebb0f1ef609ec419420c20e320ce94c65fbc8c3312448eb225"
	fileChecksum = "FeKw08M4keuw8e9gnsQZQgwg4yDOlMZfvIwzEkSOsiU="
)

func TestPresignPutChecksum(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	now := time.Date(2026, 12, 22, 2, 3, 4, 900_000_000, time.UTC)
	opts := PutURLOptions{
		ContentLength: 9, ContentType: "application/octet-stream", SHA256: fileDigest,
		Expires: 1500 * time.Millisecond,
	}
	for _, mode := range []string{ChecksumWhenRequired, ChecksumWhenSupported} {
		cfg := validConfig()
		cfg.Checksum = mode
		client, err := Open(cfg, Deps{Clock: clock.NewFake(now)})
		require.NoError(t, err)
		b, err := client.Bucket("iot-files")
		require.NoError(t, err)
		p, err := b.PresignPut(ctx, mustKey(t, "upload"), opts)
		require.NoError(t, err)
		assert.Equal(t, fileChecksum, p.Headers["X-Amz-Checksum-Sha256"])
		assert.Equal(t, now.Truncate(time.Second).Add(time.Second), p.Expires)
		u, err := url.Parse(p.URL)
		require.NoError(t, err)
		q := u.Query()
		assert.Equal(t, "1", q.Get("X-Amz-Expires"))
		assert.Equal(t, "content-length;content-type;host;x-amz-checksum-sha256", q.Get("X-Amz-SignedHeaders"))
		assert.False(t, q.Has("X-Amz-Checksum-Sha256"), "摘要必须作为请求头返回")
	}
	b, fake := newTestBucket(t, nil, nil)
	for _, invalid := range []string{fileChecksum, strings.ToUpper(fileDigest), fileDigest[1:], strings.Repeat("x", 64)} {
		opts.SHA256 = invalid
		p, err := b.PresignPut(ctx, mustKey(t, "invalid"), opts)
		require.Error(t, err)
		require.Zero(t, p)
	}
	require.Empty(t, fake.requests)
}

func TestPresignGetResponseHeaders(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Date(2026, 12, 22, 2, 3, 4, 0, time.UTC))
	b, fake := newTestBucket(t, clk, nil)
	ctx, key := t.Context(), mustKey(t, "report")
	opts := GetURLOptions{Expires: time.Minute}
	plain, err := b.PresignGet(ctx, key, opts.Expires)
	require.NoError(t, err)
	empty, err := b.PresignGetWithOptions(ctx, key, opts)
	require.NoError(t, err)
	require.Equal(t, plain, empty)

	opts.ContentDisposition = "attachment; filename*=UTF-8''%E6%97%A5%E5%BF%97.txt"
	opts.ContentType = "application/octet-stream"
	opts.Expires += 500 * time.Millisecond
	p, err := b.PresignGetWithOptions(ctx, key, opts)
	require.NoError(t, err)
	assert.Empty(t, p.Headers)
	u, err := url.Parse(p.URL)
	require.NoError(t, err)
	q := u.Query()
	assert.Equal(t, opts.ContentDisposition, q.Get("response-content-disposition"))
	assert.Equal(t, opts.ContentType, q.Get("response-content-type"))
	assert.Equal(t, plain.Expires, p.Expires)
	assert.Equal(t, "60", q.Get("X-Amz-Expires"))
	assert.Empty(t, fake.requests)
	for _, invalid := range []GetURLOptions{
		{Expires: time.Millisecond},
		{Expires: MaxPresignExpires + time.Nanosecond},
		{Expires: time.Minute, ContentDisposition: "attachment\r\nX-Other: spoof"},
		{Expires: time.Minute, ContentType: "text/plain\x00"},
		{Expires: time.Minute, ContentDisposition: "attachment; filename=日志.txt"},
	} {
		p, err := b.PresignGetWithOptions(ctx, key, invalid)
		require.Error(t, err)
		require.Zero(t, p)
	}
	_, err = b.presignGet(ctx, key, time.Time{}, opts)
	require.Error(t, err)
}

func fileTestBucket(t *testing.T, handler http.HandlerFunc) *Bucket {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	cfg := validConfig()
	cfg.Endpoint, cfg.MaxAttempts = srv.URL, 1
	c, err := Open(cfg, Deps{})
	require.NoError(t, err)
	b, err := c.Bucket("iot-files")
	require.NoError(t, err)
	return b
}

func TestHeadChecksum(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, checksum, kind, want string
		fail                       bool
	}{
		{"有摘要", fileChecksum, "FULL_OBJECT", fileDigest, false},
		{"兼容未指定类型", fileChecksum, "", fileDigest, false},
		{"忽略用户元数据", "", "", "", false},
		{"分片组合摘要", fileChecksum + "-2", "COMPOSITE", "", false},
		{"Base64 非法", strings.Repeat("!", len(fileChecksum)), "", "", true},
		{"解码后长度不符", strings.Repeat("A", len(fileChecksum)), "", "", true},
		{"长度错误", base64.StdEncoding.EncodeToString([]byte("short")), "", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b := fileTestBucket(t, func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodHead, r.Method)
				assert.Equal(t, "ENABLED", r.Header.Get("X-Amz-Checksum-Mode"))
				w.Header().Set("X-Amz-Meta-Sha256", "ignored")
				w.Header().Set("X-Amz-Checksum-Sha256", tc.checksum)
				w.Header().Set("X-Amz-Checksum-Type", tc.kind)
			})
			info, err := b.Head(t.Context(), mustKey(t, "upload"))
			if tc.fail {
				require.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
				require.Zero(t, info)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, info.SHA256)
		})
	}
}

func TestRangeBounds(t *testing.T) {
	t.Parallel()
	b, fake := newTestBucket(t, nil, nil)
	key := mustKey(t, "firmware")
	for _, tc := range []struct {
		k            Key
		offset, size int64
	}{
		{Key{}, 0, 1}, {key, -1, 1}, {key, 0, 0}, {key, 0, -1}, {key, math.MaxInt64 - 1, 2},
	} {
		data, err := b.GetRange(t.Context(), tc.k, tc.offset, tc.size)
		require.Error(t, err)
		require.Nil(t, data)
	}
	_, err := b.GetRange(t.Context(), key, 0, MaxRangeSize+1)
	require.ErrorIs(t, err, ErrTooLarge)
	assert.Empty(t, fake.requests)
	_, err = b.GetRange(t.Context(), mustKey(t, "missing"), 0, MaxRangeSize)
	require.ErrorIs(t, err, ErrNotFound)
}

func TestRangeResponse(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, interval, body string
		chunked              bool
		want                 string
	}{
		{"完整分段", "bytes 2-4/6", "234", false, "234"},
		{"分块传输", "bytes 2-4/5", "234", true, "234"},
		{"忽略范围", "", "123", false, ""},
		{"偏移错误", "bytes 1-3/6", "123", false, ""},
		{"对象长度不足", "bytes 2-4/4", "234", false, ""},
		{"总长非法", "bytes 2-4/x", "234", false, ""},
		{"短读", "bytes 2-4/6", "23", true, ""},
		{"越过请求长度", "bytes 2-4/6", "2345", true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b := fileTestBucket(t, func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "bytes=2-4", r.Header.Get("Range"))
				if tc.interval != "" {
					w.Header().Set("Content-Range", tc.interval)
					w.WriteHeader(http.StatusPartialContent)
				}
				if tc.chunked {
					assert.NoError(t, http.NewResponseController(w).Flush())
				}
				_, _ = w.Write([]byte(tc.body))
			})
			data, err := b.GetRange(t.Context(), mustKey(t, "firmware"), 2, 3)
			if tc.want == "" {
				require.Error(t, err)
				require.Nil(t, data)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, string(data))
		})
	}
}

func TestRangeInterrupted(t *testing.T) {
	t.Parallel()
	b := fileTestBucket(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "3")
		w.Header().Set("Content-Range", "bytes 0-2/3")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte("ab"))
	})
	data, err := b.GetRange(t.Context(), mustKey(t, "firmware"), 0, 3)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Nil(t, data, "传输中断不能返回截断的固件块")
}

// FuzzDeviceChecksum 校验设备摘要与 S3 头的双向转换，拒绝非规范输入。
func FuzzDeviceChecksum(f *testing.F) {
	for _, seed := range []string{fileDigest, fileChecksum, "!", "", strings.Repeat("0", 64)} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		encoded, err := checksumHeader(raw)
		if err == nil {
			got, err := fullSHA256(&s3.HeadObjectOutput{ChecksumSHA256: &encoded})
			require.NoError(t, err)
			require.Equal(t, raw, got)
		}
		got, err := fullSHA256(&s3.HeadObjectOutput{ChecksumSHA256: &raw})
		if err == nil && got != "" {
			value, err := checksumHeader(got)
			require.NoError(t, err)
			require.Equal(t, raw, value)
		}
	})
}
