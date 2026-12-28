package oss

import (
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
)

func TestPresignGetAt(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 12, 28, 0, 0, 0, 0, time.FixedZone("UTC+8", 8*60*60))
	clk := clock.NewFake(at.Add(time.Minute))
	b, fake := newTestBucket(t, clk, nil)
	key := mustKey(t, "firmware.bin")
	const ttl = 167 * time.Hour

	sign := func(at time.Time, d time.Duration) PresignedRequest {
		t.Helper()
		p, err := b.PresignGetAt(t.Context(), key, at, d)
		require.NoError(t, err)
		return p
	}
	first := sign(at, ttl+time.Hour)
	assert.Equal(t, http.MethodGet, first.Method)
	assert.Empty(t, first.Headers)
	u, err := url.Parse(first.URL)
	require.NoError(t, err)
	assert.Equal(t, "s3.example.com", u.Host)
	assert.Equal(t, "20261227T160000Z", u.Query().Get("X-Amz-Date"))
	assert.Equal(t, "604800", u.Query().Get("X-Amz-Expires"))
	assert.Equal(t, at.UTC().Add(MaxPresignExpires), first.Expires)

	clk.Advance(59*time.Minute - time.Nanosecond)
	retry := sign(at.UTC().Add(999*time.Millisecond), ttl+time.Hour)
	assert.True(t, first.URL == retry.URL, "同一签名秒内不受时区、亚秒和客户端时钟影响")
	assert.Equal(t, first.Expires, retry.Expires)
	assert.GreaterOrEqual(t, clk.Until(retry.Expires), ttl)
	clk.Advance(time.Nanosecond)
	next := sign(clk.Now().Truncate(time.Hour), ttl+time.Hour)
	assert.True(t, first.URL != next.URL, "跨小时使用新签名时间")
	assert.True(t, first.URL != sign(at, ttl).URL, "有效期参与签名")
	partial := sign(at, time.Second+999*time.Millisecond)
	assert.Equal(t, at.UTC().Add(time.Second), partial.Expires, "有效期与签名参数一样按整秒计")
	assert.Empty(t, fake.requests, "签名不读取对象")
}

func TestPresignGetAtInvalid(t *testing.T) {
	t.Parallel()
	b, _ := newTestBucket(t, nil, nil)
	key := mustKey(t, "firmware.bin")
	at := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	for _, tt := range []struct {
		name    string
		key     Key
		at      time.Time
		expires time.Duration
	}{
		{"未校验的键", Key{}, at, time.Hour},
		{"未指定签名时间", key, time.Time{}, time.Hour},
		{"零有效期", key, at, 0},
		{"有效期不足一秒", key, at, time.Second - time.Nanosecond},
		{"超过七天", key, at, 168*time.Hour + time.Nanosecond},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p, err := b.PresignGetAt(t.Context(), tt.key, tt.at, tt.expires)
			require.Error(t, err)
			assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
			assert.Zero(t, p)
		})
	}
}
