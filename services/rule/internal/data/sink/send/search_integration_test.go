//go:build integration

package send

import (
	"crypto/rand"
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

func startSearch(t *testing.T, m *biz.Material) sinkDatabase {
	t.Helper()
	password := rand.Text()
	d := startDatabase(t, "elasticsearch:8.17.3", "9200/tcp",
		testcontainers.WithEnv(map[string]string{
			"discovery.type": "single-node", "ingest.geoip.downloader.enabled": "false", "xpack.ml.enabled": "false",
			"xpack.security.enabled": "true", "xpack.security.http.ssl.enabled": "false",
			"xpack.security.authc.token.enabled": "true", "ELASTIC_PASSWORD": password,
			// 默认在宿主磁盘占用超过 90% 时不再分配分片，写请求会一直等到超时。
			"cluster.routing.allocation.disk.threshold_enabled": "false",
			"ES_JAVA_OPTS": "-Xms512m -Xmx512m -XX:ActiveProcessorCount=2",
		}),
		testcontainers.WithWaitStrategyAndDeadline(2*time.Minute,
			wait.ForHTTP("/_cluster/health").WithBasicAuth("elastic", password).
				WithPort("9200/tcp").WithStartupTimeout(2*time.Minute)))
	admin := databaseAttempt(m, biz.Send)
	admin.m.Credential.Scheme = "account"
	admin.m.Credential.Login = "elastic"
	admin.m.Credential.Secret = []byte(password)
	response := d.exchange(t, admin, operation{
		http.MethodPost, "/_security/oauth2/token", "application/json", []byte(`{"grant_type":"client_credentials"}`),
	})
	require.Equal(t, http.StatusOK, response.StatusCode)
	var token struct {
		Token string `json:"access_token"`
	}
	require.NoError(t, json.Unmarshal(response.Body, &token))
	require.NotEmpty(t, token.Token)
	m.Credential.Secret = []byte(token.Token)
	return d
}

func (d sinkDatabase) createIndex(t *testing.T, m *biz.Material, body string) {
	t.Helper()
	response := d.exchange(t, databaseAttempt(m, biz.Send),
		operation{http.MethodPut, "/" + m.Config.Index, "application/json", []byte(body)})
	require.Equal(t, http.StatusOK, response.StatusCode)
}

func TestElasticBulkCreateAndVerify(t *testing.T) {
	m := testAttempt(biz.Elastic, biz.Send).m
	d := startSearch(t, m)
	d.createIndex(t, m, `{"settings":{"number_of_replicas":0},"mappings":{"dynamic":"strict","properties":{
		"target_id":{"type":"keyword"},"message_id":{"type":"keyword"},"payload_digest":{"type":"keyword"},
		"payload":{"type":"binary"},"signature":{"type":"keyword"},"event_time":{"type":"long"}
	}}}`)
	require.Equal(t, biz.Confirmed, d.deliver(t, m, biz.ProbeOnly).Kind)
	bad := *m
	bad.Config.Index = "incomplete"
	d.createIndex(t, &bad, `{"settings":{"number_of_replicas":0},"mappings":{"dynamic":"strict",
		"properties":{"message_id":{"type":"keyword"}}}}`)
	require.Equal(t, biz.Rejected, d.deliver(t, &bad, biz.ProbeOnly).Kind)
	rejected := d.deliver(t, &bad, biz.Send)
	require.Equal(t, biz.Rejected, rejected.Kind)
	require.Equal(t, "DOCUMENT_REJECTED", rejected.Reason)
	require.Equal(t, biz.Absent, d.deliver(t, &bad, biz.Query).Kind)
	require.Equal(t, biz.Absent, d.deliver(t, m, biz.Query).Kind)
	require.Equal(t, biz.Confirmed, d.deliver(t, m, biz.Send).Kind)
	// 重复创建返回 HTTP 200 和单项 409，必须再查正文摘要才能确认。
	duplicate := d.deliver(t, m, biz.Send)
	require.Equal(t, biz.Ambiguous, duplicate.Kind)
	require.Equal(t, "DOCUMENT_EXISTS", duplicate.Reason)
	require.Equal(t, biz.Confirmed, d.deliver(t, m, biz.Query).Kind)
	d.checkSearchDocument(t, m)
	mismatch := *m
	mismatch.Digest[0] ^= 1
	require.Equal(t, biz.Conflict, d.deliver(t, &mismatch, biz.Query).Kind)
	second := *m
	second.ActionID = idgen.NewString()
	d.loseReply(t, &second)
	require.Equal(t, biz.Confirmed, d.deliver(t, &second, biz.Query).Kind)
	d.checkSearchDocument(t, &second)
}

func (d sinkDatabase) checkSearchDocument(t *testing.T, m *biz.Material) {
	t.Helper()
	op := operation{method: http.MethodGet, path: "/" + m.Config.Index + "/_doc/" + m.ActionID}
	response := d.exchange(t, databaseAttempt(m, biz.Query), op)
	require.Equal(t, http.StatusOK, response.StatusCode)
	var item struct {
		Index   string   `json:"_index"`
		ID      string   `json:"_id"`
		Version int      `json:"_version"`
		Source  document `json:"_source"`
	}
	require.NoError(t, json.Unmarshal(response.Body, &item))
	require.Equal(t, m.Config.Index, item.Index)
	require.Equal(t, m.ActionID, item.ID)
	require.Equal(t, 1, item.Version)
	checkSinkDocument(t, m, item.Source)
}
