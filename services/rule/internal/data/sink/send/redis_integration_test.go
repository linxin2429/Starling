//go:build integration

package send

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// Valkey 夹具只在本次容器映射的明文端口上提供 RESP。每个尝试独占连接，走实际 AUTH 和命令编解码。
func exchangeValkey(t *testing.T, addr string, m biz.Material) (biz.Outcome, bool, error) {
	t.Helper()
	ctx := t.Context()
	db := isolatedDatabase(t, addr)
	conn, err := db.client.Dialer().DialContext(ctx, "tcp", db.endpoint)
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close()) }()
	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
	a := testAttempt(biz.Redis, m.Purpose)
	if m.Purpose != biz.Send {
		m.Payload = nil
	}
	*a.m = m
	got, err := a.exchange(ctx, newSession(conn))
	return got, a.started.Load(), err
}

func checkValkey(t *testing.T, addr string, m biz.Material, kind, reason string) {
	t.Helper()
	got, started, err := exchangeValkey(t, addr, m)
	require.NoError(t, err)
	require.True(t, started)
	require.Equal(t, kind, got.Kind)
	require.Equal(t, reason, got.Reason)
}

// 用接收方的字段约定解码，避免发送端和断言同时依赖 row 或 document。
func checkValkeyRecord(t *testing.T, body []byte, m *biz.Material) {
	t.Helper()
	var record struct {
		Target    string `json:"target_id"`
		Message   string `json:"message_id"`
		Body      []byte `json:"payload"`
		SHA256    string `json:"payload_digest"`
		Signature string `json:"signature"`
		EventTime int64  `json:"event_time"`
	}
	require.NoError(t, json.Unmarshal(body, &record, json.RejectUnknownMembers(true)))
	require.Equal(t, m.TargetID, record.Target)
	require.Equal(t, m.ActionID, record.Message)
	require.Equal(t, m.Payload, record.Body)
	require.Equal(t, m.EventTime.UnixMilli(), record.EventTime)
	sum := sha256.Sum256(record.Body)
	require.Equal(t, hex.EncodeToString(sum[:]), record.SHA256)
	require.Equal(t, m.Signature, record.Signature)
	require.NoError(t, egress.VerifySignature(record.Signature, m.Credential.SigningKey, record.Body, m.EventTime, 0))
}

func TestValkeySingleKeyDelivery(t *testing.T) {
	ctx := t.Context()
	server, err := testutil.StartValkey(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, server.Terminate()) })
	admin := server.NewClient(t)
	item := *testAttempt(biz.Redis, biz.Send).m
	err = admin.Do(ctx, "ACL", "SETUSER", item.Credential.Login, "on", ">"+string(item.Credential.Secret),
		"~cold:*", "+ping", "+get", "+set").Err()
	require.NoError(t, err)
	key := func(m *biz.Material) string {
		return "cold:" + strings.ReplaceAll(m.TargetID, "-", "") + ":" + strings.ReplaceAll(m.ActionID, "-", "")
	}
	probe, query := item, item
	probe.Purpose, query.Purpose = biz.ProbeOnly, biz.Query
	checkValkey(t, server.Addr, probe, biz.Confirmed, "PING")
	checkValkey(t, server.Addr, query, biz.Absent, "KEY_MISSING")
	bad := item
	bad.Credential.Secret = []byte(rand.Text())
	_, started, err := exchangeValkey(t, server.Addr, bad)
	require.ErrorIs(t, err, errAuth)
	require.False(t, started)
	denied := item
	denied.Config.Prefix = "denied"
	_, started, err = exchangeValkey(t, server.Addr, denied)
	require.ErrorIs(t, err, errAuth)
	require.True(t, started)
	n, err := admin.DBSize(ctx).Result()
	require.NoError(t, err)
	require.Zero(t, n)

	checkValkey(t, server.Addr, item, biz.Confirmed, "VALUE_INSERTED")
	stored, err := admin.Get(ctx, key(&item)).Bytes()
	require.NoError(t, err)
	checkValkeyRecord(t, stored, &item)
	ttl, err := admin.PTTL(ctx, key(&item)).Result()
	require.NoError(t, err)
	require.Greater(t, ttl, 30*24*time.Hour-time.Minute)
	require.LessOrEqual(t, ttl, 30*24*time.Hour)
	expiry, err := admin.Do(ctx, "PEXPIRETIME", key(&item)).Int64()
	require.NoError(t, err)

	// 重试只能读取现有记录，即使新的请求提出更长的保留期，也不能刷新已有键。
	retry := item
	retry.Config.DedupRetention = 45 * 24 * time.Hour
	checkValkey(t, server.Addr, retry, biz.Confirmed, "MATCHED")
	checkValkey(t, server.Addr, query, biz.Confirmed, "MATCHED")
	conflict := item
	conflict.Payload = []byte(`{"value":19.2}`)
	conflict.Digest = sha256.Sum256(conflict.Payload)
	conflict.Signature = egress.Sign(item.Credential.SigningKey, item.EventTime, conflict.Payload)
	checkValkey(t, server.Addr, conflict, biz.Conflict, "VALUE_MISMATCH")
	current, err := admin.Get(ctx, key(&item)).Bytes()
	require.NoError(t, err)
	require.Equal(t, stored, current)
	after, err := admin.Do(ctx, "PEXPIRETIME", key(&item)).Int64()
	require.NoError(t, err)
	require.Equal(t, expiry, after)

	// 同一动作在另一个目标下使用独立键，较长的保留承诺也须生效。
	retry.TargetID = idgen.NewString()
	checkValkey(t, server.Addr, retry, biz.Confirmed, "VALUE_INSERTED")
	second, err := admin.Get(ctx, key(&retry)).Bytes()
	require.NoError(t, err)
	checkValkeyRecord(t, second, &retry)
	ttl, err = admin.PTTL(ctx, key(&retry)).Result()
	require.NoError(t, err)
	require.Greater(t, ttl, retry.Config.DedupRetention-time.Minute)
	require.LessOrEqual(t, ttl, retry.Config.DedupRetention)
	n, err = admin.DBSize(ctx).Result()
	require.NoError(t, err)
	require.Equal(t, int64(2), n)
}
