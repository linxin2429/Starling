//go:build integration

package oss_test

import (
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/oss"
)

// 两个客户端代表两个独立副本。验证整点签名的完整地址可复用，并从 SeaweedFS 读回原文。
func TestPresignGetAtDownload(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	b, _ := newBucket(t)
	other, _ := newBucket(t)
	key := newKey(t, idgen.New(), "firmware.bin")
	want := []byte{0, 1, 2, 3, 0xff}
	require.NoError(t, b.Put(ctx, key, want, "application/octet-stream"))

	at := clock.Real().Now().UTC().Truncate(time.Hour)
	p, err := b.PresignGetAt(ctx, key, at, oss.MaxPresignExpires)
	require.NoError(t, err)
	retry, err := other.PresignGetAt(ctx, key, at, oss.MaxPresignExpires)
	require.NoError(t, err)
	require.True(t, p.URL == retry.URL, "两个副本须签出逐字节相同的地址")
	assert.Equal(t, at.Add(168*time.Hour), retry.Expires)
	for _, tt := range []struct {
		name      string
		signed    oss.PresignedRequest
		byteRange string
		status    int
		want      []byte
	}{
		{"完整下载", p, "", http.StatusOK, want},
		{"另一副本签发后从偏移 2 续传", retry, "bytes=2-", http.StatusPartialContent, want[2:]},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(t.Context(), tt.signed.Method, tt.signed.URL, http.NoBody)
			require.NoError(t, err)
			if tt.byteRange != "" {
				req.Header.Set("Range", tt.byteRange)
			}
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			got, err := io.ReadAll(resp.Body)
			require.NoError(t, resp.Body.Close())
			require.NoError(t, err)
			require.Equal(t, tt.status, resp.StatusCode)
			assert.Equal(t, tt.want, got)
		})
	}
}
