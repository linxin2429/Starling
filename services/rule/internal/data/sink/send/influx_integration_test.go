//go:build integration

package send

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/csv"
	"encoding/hex"
	"encoding/json/v2"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

func TestInfluxPointIdentity(t *testing.T) {
	m := testAttempt(biz.Influx, biz.Send).m
	m.EventTime = clock.Real().Now().UTC().Add(-time.Minute).Truncate(time.Millisecond)
	m.WriteTime = m.EventTime.Add(123456 * time.Nanosecond)
	d := startDatabase(t, "influxdb:2.7.12", "8086/tcp",
		testcontainers.WithWaitStrategyAndDeadline(90*time.Second,
			wait.ForHTTP("/health").WithPort("8086/tcp").WithStartupTimeout(90*time.Second)))
	setup, err := json.Marshal(map[string]string{
		"username": m.Credential.Login, "password": rand.Text(), "org": m.Config.Org,
		"bucket": m.Config.Bucket, "token": string(m.Credential.Secret),
	})
	require.NoError(t, err)
	a := databaseAttempt(m, biz.Send)
	a.m.Credential.Scheme = ""
	response := d.exchange(t, a, operation{http.MethodPost, "/api/v2/setup", "application/json", setup})
	require.Equal(t, http.StatusCreated, response.StatusCode)
	require.Equal(t, biz.Confirmed, d.deliver(t, m, biz.ProbeOnly).Kind)
	bad := *m
	bad.Config.Bucket = "missing"
	require.Equal(t, biz.Rejected, d.deliver(t, &bad, biz.ProbeOnly).Kind)
	require.Equal(t, biz.Rejected, d.deliver(t, &bad, biz.Send).Kind)
	bad = *m
	bad.Credential.Secret = []byte(rand.Text())
	require.Equal(t, biz.PolicyBlocked, d.deliver(t, &bad, biz.ProbeOnly).Kind)
	// 同一动作重发覆盖原纳秒时间点。相同业务时间的另一动作仍写入独立位置。
	require.Equal(t, biz.Confirmed, d.deliver(t, m, biz.Send).Kind)
	require.Equal(t, biz.Confirmed, d.deliver(t, m, biz.Send).Kind)
	second := *m
	second.ActionID = idgen.NewString()
	second.WriteTime = m.WriteTime.Add(time.Nanosecond)
	d.loseReply(t, &second)
	d.checkInflux(t, m, &second)
}

func (d sinkDatabase) checkInflux(t *testing.T, first, second *biz.Material) {
	t.Helper()
	flux := `from(bucket:"records")
		|> range(start: -5m)
		|> filter(fn:(r)=>r._measurement == "temp")
		|> pivot(rowKey:["_time"],columnKey:["_field"],valueColumn:"_value")`
	query, err := json.Marshal(map[string]string{"query": flux, "type": "flux"})
	require.NoError(t, err)
	op := operation{http.MethodPost, "/api/v2/query?org=sales", "application/json", query}
	response := d.exchange(t, databaseAttempt(first, biz.Query), op)
	require.Equal(t, http.StatusOK, response.StatusCode)
	r := csv.NewReader(bytes.NewReader(response.Body))
	r.Comment = '#'
	rows, err := r.ReadAll()
	require.NoError(t, err)
	require.Len(t, rows, 3)
	want := map[string]*biz.Material{first.ActionID: first, second.ActionID: second}
	for _, row := range rows[1:] {
		fields := make(map[string]string, len(row))
		for n, name := range rows[0] {
			fields[name] = row[n]
		}
		id := fields["message_id"]
		require.Contains(t, want, id)
		m := want[id]
		require.Equal(t, compact(m.TargetID), fields["target"])
		require.Equal(t, m.Config.Measurement, fields["_measurement"])
		require.Equal(t, m.WriteTime.Format(time.RFC3339Nano), fields["_time"])
		require.Equal(t, strconv.FormatInt(m.EventTime.UnixMilli(), 10), fields["event_time"])
		require.Equal(t, m.Signature, fields["signature"])
		require.Equal(t, hex.EncodeToString(m.Digest[:]), fields["payload_digest"])
		require.Equal(t, base64.StdEncoding.EncodeToString(m.Payload), fields["payload"])
		delete(want, id)
	}
	require.Empty(t, want)
}
