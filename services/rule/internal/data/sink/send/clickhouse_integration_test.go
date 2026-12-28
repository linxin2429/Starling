//go:build integration

package send

import (
	"bytes"
	"encoding/json/v2"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/linxin2429/Starling/pkg/idgen"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

func (d sinkDatabase) clickSQL(t *testing.T, m *biz.Material, sql string) []byte {
	t.Helper()
	a := databaseAttempt(m, biz.Send)
	resp := d.exchange(t, a, operation{http.MethodPost, "/?wait_end_of_query=1", "text/plain", []byte(sql)})
	require.Equal(t, http.StatusOK, resp.StatusCode, "%s", resp.Body)
	require.Empty(t, resp.Header.Get("X-ClickHouse-Exception-Code"))
	return resp.Body
}

func TestClickHouseInsertAndLostReply(t *testing.T) {
	m := testAttempt(biz.ClickHouse, biz.Send).m
	d := startDatabase(t, "clickhouse/clickhouse-server:25.8.4.13", "8123/tcp",
		testcontainers.WithEnv(map[string]string{
			"CLICKHOUSE_USER": m.Credential.Login, "CLICKHOUSE_PASSWORD": string(m.Credential.Secret),
			"CLICKHOUSE_DB": m.Config.Database,
		}),
		testcontainers.WithWaitStrategyAndDeadline(90*time.Second,
			wait.ForHTTP("/ping").WithPort("8123/tcp").WithStartupTimeout(90*time.Second)))
	// 仅本测试表开启有限块去重，query_id 本身不能保证重复插入幂等。
	d.clickSQL(t, m, `CREATE TABLE archive.daily (
		target_id String, message_id String, payload_digest String,
		payload String, signature String, event_time Int64)
		ENGINE=MergeTree ORDER BY (target_id,message_id) SETTINGS non_replicated_deduplication_window=100`)
	d.clickSQL(t, m, "CREATE TABLE archive.incomplete(message_id String) ENGINE=Memory")
	require.Equal(t, biz.Confirmed, d.deliver(t, m, biz.ProbeOnly).Kind)
	bad := *m
	bad.Config.Table = "incomplete"
	require.Equal(t, biz.Rejected, d.deliver(t, &bad, biz.ProbeOnly).Kind)
	require.Equal(t, biz.Confirmed, d.deliver(t, m, biz.Send).Kind)
	require.Equal(t, biz.Confirmed, d.deliver(t, m, biz.Send).Kind)
	second := *m
	second.ActionID = idgen.NewString()
	d.loseReply(t, &second)
	data := d.clickSQL(t, m, `SELECT target_id,message_id,payload_digest,payload,signature,event_time
		FROM archive.daily LIMIT 3 SETTINGS output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow`)
	rows := bytes.Split(bytes.TrimSpace(data), []byte{'\n'})
	require.Len(t, rows, 2)
	want := map[string]*biz.Material{m.ActionID: m, second.ActionID: &second}
	for _, row := range rows {
		var got document
		require.NoError(t, json.Unmarshal(row, &got))
		require.Contains(t, want, got.ID)
		checkSinkDocument(t, want[got.ID], got)
		delete(want, got.ID)
	}
	require.Empty(t, want)
}
