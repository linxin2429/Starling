package service

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/ratelimit"
)

// ipLimiter 记录收到的客户端 IP，deny 为真时返回限流错误。
type ipLimiter struct {
	mu   sync.Mutex
	seen []netip.Addr
	deny bool
}

func (l *ipLimiter) AllowIP(_ context.Context, client netip.Addr) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.seen = append(l.seen, client)
	if l.deny {
		return ratelimit.Result{RetryAfter: 1500 * time.Millisecond}.Err()
	}
	return nil
}

// TestIPRateLimit：按 ClientIP 还原的地址限流；超限返回统一错误体 429 与 Retry-After（向上取整到秒），不进入后续处理。
func TestIPRateLimit(t *testing.T) {
	t.Parallel()
	ew := httpx.ErrorWriter{Catalog: errorx.NewCatalog(), Domain: "apigw.iot"}
	RegisterMessages(ew.Catalog)
	for _, deny := range []bool{false, true} {
		l := &ipLimiter{deny: deny}
		var reached bool
		h := httpx.Chain(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { reached = true }),
			httpx.ClientIP(nil), IPRateLimit(l, ew))
		r := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/.well-known/jwks.json", http.NoBody)
		r.RemoteAddr = "203.0.113.7:4321"
		r.Header.Set("X-Forwarded-For", "6.6.6.6") // 对端不是可信代理，忽略
		r.Header.Set("Accept-Language", "en")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		assert.Equal(t, []netip.Addr{netip.MustParseAddr("203.0.113.7")}, l.seen)
		assert.Equal(t, !deny, reached)
		if !deny {
			continue
		}
		require.Equal(t, http.StatusTooManyRequests, w.Code)
		assert.Equal(t, "2", w.Header().Get("Retry-After"))
		assert.Contains(t, w.Body.String(), `"reason":"RATE_LIMITED"`)
		assert.Contains(t, w.Body.String(), "Too many requests")
	}
}
