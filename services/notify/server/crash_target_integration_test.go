//go:build integration

package server

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
	"github.com/linxin2429/Starling/services/notify/internal/data/adapter"
)

// 受控目标持有自己的库与签收密钥。相同 ID 只能产生一次效果，额外记录每次 SEND 与 QUERY。
type crashTarget struct {
	pool             *db.DB
	signing, receipt []byte
	clk              *clock.Fake
	drop             bool
	requests         atomic.Int64
}

func startCrashTarget(t *testing.T, c *crashConfig, pg *testutil.Postgres) *crashTarget {
	t.Helper()
	d := pg.NewDatabase(t)
	cfg := db.DefaultConfig("notify")
	cfg.DSN, cfg.Password = d.MigratorDSN, d.Password
	pool, err := db.Open(t.Context(), cfg)
	requireOK(t, err)
	t.Cleanup(pool.Close)
	requireOK(t, pool.Conn(t.Context()).Exec(`CREATE TABLE crash_target (
        id uuid PRIMARY KEY, digest text NOT NULL, receipt_id uuid NOT NULL, committed_at timestamptz NOT NULL,
        calls bigint NOT NULL DEFAULT 1, queries bigint NOT NULL DEFAULT 0)`).Error)
	target := &crashTarget{pool: pool, signing: dispatchTestKey(), clk: clock.NewFake(c.At), drop: c.Point == crashQuery}
	if c.Point != crashLost {
		target.receipt = dispatchTestKey()
	}
	server := httptest.NewServer(target)
	t.Cleanup(server.Close)
	c.Target = server.URL
	return target
}

func (s *crashTarget) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.requests.Add(1)
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 65536))
	now := s.clk.Now()
	if err != nil || r.Method != http.MethodPost ||
		egress.VerifySignature(r.Header.Get(egress.HeaderSignature), s.signing, body, now, egress.DefaultSignatureTolerance) != nil {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	id := r.Header.Get(egress.HeaderMessageID)
	var receiptID, digest string
	var committed time.Time
	sql := s.pool.Conn(r.Context())
	switch r.URL.Path {
	case "/receive":
		var msg crashMessage
		if dispatch.Decode(body, &msg) != nil || msg.Version != 1 || msg.MessageID != id || msg.Text == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		hash := sha256.Sum256(body)
		digest = hex.EncodeToString(hash[:])
		err = sql.Raw(`INSERT INTO crash_target(id,digest,receipt_id,committed_at) VALUES (?,?,?,?)
            ON CONFLICT(id) DO UPDATE SET calls=crash_target.calls+1 WHERE crash_target.digest=excluded.digest
            RETURNING receipt_id,committed_at`, id, digest, idgen.New(), now).Row().Scan(&receiptID, &committed)
	case "/query":
		var query struct {
			Version   int    `json:"version"`
			MessageID string `json:"messageId"`
			Digest    string `json:"requestSha256"`
		}
		if len(s.receipt) == 0 || dispatch.Decode(body, &query) != nil || query.Version != 1 || query.MessageID != id {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		digest = query.Digest
		err = sql.Raw(`UPDATE crash_target SET queries=queries+1 WHERE id=? AND digest=? RETURNING receipt_id,committed_at`,
			id, digest).Row().Scan(&receiptID, &committed)
	default:
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if err != nil {
		w.WriteHeader(http.StatusConflict)
		return
	}
	// 仅在目标完成提交后断开连接，原签收行仍可由精确查询取回。
	if s.drop && r.URL.Path == "/receive" {
		conn, _, hijackErr := http.NewResponseController(w).Hijack()
		if hijackErr != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_ = conn.Close()
		return
	}
	if len(s.receipt) == 0 {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	raw, err := dispatch.Encode(map[string]any{
		"version": 1, "state": "COMMITTED", "messageId": id, "requestSha256": digest,
		"receiptId": receiptID, "committedAt": committed.UTC(),
	})
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Iot-Receipt-Signature", egress.Sign(s.receipt, now, raw))
	_, _ = w.Write(raw)
}

func (s *crashTarget) verify(t *testing.T, proof crashProof, queries int) {
	t.Helper()
	var n, calls, reads, matched int
	requireOK(t, s.pool.Conn(t.Context()).Raw(`SELECT count(*),coalesce(sum(calls),0),coalesce(sum(queries),0),
        count(*) FILTER (WHERE id::text=? AND digest=?) FROM crash_target`, proof.DispatchID, proof.Digest).Row().Scan(&n, &calls, &reads, &matched))
	effects := 1
	if proof.DispatchID == "" {
		effects = 0
	}
	require.Equal(t, []int{effects, effects, queries, effects}, []int{n, calls, reads, matched})
	require.Equal(t, int64(effects+queries), s.requests.Load())
}

// 受控接收方按 Webhook 契约定义字段顺序。发送前另与实际适配器的原文摘要比对。
type crashMessage struct {
	Version    int       `json:"version"`
	MessageID  string    `json:"messageId"`
	Category   string    `json:"category"`
	Event      string    `json:"event"`
	Severity   int       `json:"severity"`
	Count      int       `json:"count"`
	OccurredAt time.Time `json:"occurredAt"`
	Text       string    `json:"text"`
	ExpiresAt  time.Time `json:"expiresAt"`
}

func crashWire(t *testing.T, clk clock.Clock, c crashConfig, m dispatch.Material) (dispatch.Observation, string) {
	t.Helper()
	// 只有父进程启动的字面回环地址，调用不会解析渠道域名。
	addr, err := netip.ParseAddrPort(strings.TrimPrefix(c.Target, "http://"))
	requireOK(t, err)
	require.Equal(t, netip.MustParseAddr("127.0.0.1"), addr.Addr())
	cfg := egress.DefaultConfig()
	cfg.MaxRedirects = 0
	cfg.Policy = egress.PolicyConfig{AllowCIDRs: []string{addr.Addr().String()}, AllowedPorts: []int{int(addr.Port())}}
	client, err := egress.NewClient(cfg, egress.WithClock(clk))
	requireOK(t, err)
	t.Cleanup(client.CloseIdleConnections)
	digest, err := adapter.WebhookDigest(m)
	requireOK(t, err)
	req := egress.Request{URL: c.Target + "/receive", Secret: m.Endpoint.SigningKey, MessageID: m.DispatchID}
	if m.Operation == dispatch.Query {
		req.URL = c.Target + "/query"
		req.Body, err = dispatch.Encode(map[string]any{"version": 1, "messageId": m.DispatchID, "requestSha256": digest})
		requireOK(t, err)
	} else {
		req.Body, err = dispatch.Encode(crashMessage{
			Version: 1, MessageID: m.DispatchID, Category: m.Content.Category, Event: m.Content.Event,
			Severity: m.Content.Severity, Count: m.Content.Count, OccurredAt: m.Content.OccurredAt.UTC(),
			Text: m.Content.Text, ExpiresAt: m.Deadline.UTC(),
		})
		requireOK(t, err)
		hash := sha256.Sum256(req.Body)
		require.Equal(t, digest, hex.EncodeToString(hash[:]))
	}
	check := func() error { return m.Check(clk.Now()) }
	resp, err := client.Send(egress.WithPermit(t.Context(), check, check), req)
	o := dispatch.Observation{StartedAt: clk.Now(), ObservedAt: clk.Now(), Evidence: dispatch.Evidence{TargetKey: m.TargetKey}}
	if c.Point == crashQuery && m.Operation == dispatch.Send {
		require.Error(t, err)
		require.Nil(t, resp)
		o.Result, o.Evidence.Reason = dispatch.Unknown, "TRANSPORT"
		return o, digest
	}
	requireOK(t, err)
	o.Result, o.Evidence.Kind = dispatch.Accepted, "HTTP_ACCEPTED"
	if !m.SignedReceipt {
		require.Equal(t, http.StatusAccepted, resp.StatusCode)
		return o, digest
	}
	require.Equal(t, http.StatusOK, resp.StatusCode)
	if m.Operation == dispatch.Query {
		o.Result, o.Evidence.Kind, o.Evidence.Reason = dispatch.Pending, "", "NO_RECEIPT"
	}
	o.Evidence.ReceiptBody = resp.Body
	o.Evidence.ReceiptSignature = resp.Header.Get("X-Iot-Receipt-Signature")
	require.NotEmpty(t, o.Evidence.ReceiptSignature)
	return o, digest
}
