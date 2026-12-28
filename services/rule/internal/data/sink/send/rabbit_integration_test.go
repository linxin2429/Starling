//go:build integration

package send

import (
	"crypto/x509"
	"encoding/base64"
	"encoding/json/v2"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/linxin2429/Starling/pkg/egress"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

type rabbitManagement struct {
	port        brokerPort
	credentials *biz.Credential
}

func (r rabbitManagement) api(t *testing.T, method, path, body string, status int) []byte {
	t.Helper()
	user := r.credentials.Login + ":" + string(r.credentials.Secret)
	resp, err := r.port.client.Send(t.Context(), egress.Request{
		Method: method, URL: "http://" + r.port.addr + "/api/" + path,
		Header: http.Header{
			"Content-Type":  {"application/json"},
			"Authorization": {"Basic " + base64.StdEncoding.EncodeToString([]byte(user))},
		}, Body: []byte(body),
	})
	require.NoError(t, err)
	require.Equal(t, status, resp.StatusCode, path)
	return resp.Body
}

func (r rabbitManagement) assertQueue(t *testing.T, expected ...*biz.Material) {
	t.Helper()
	// 由管理插件独立解码消息，发布确认和退回都处理完毕后再一次性读取。
	const body = `{"count":10,"ackmode":"ack_requeue_false","encoding":"base64","truncate":65536}`
	raw := r.api(t, http.MethodPost, "queues/%2F/cold/get", body, http.StatusOK)
	var messages []struct {
		Exchange   string `json:"exchange"`
		RoutingKey string `json:"routing_key"`
		Encoding   string `json:"payload_encoding"`
		Payload    []byte `json:"payload"`
		Properties struct {
			MessageID    string            `json:"message_id"`
			DeliveryMode int               `json:"delivery_mode"`
			ContentType  string            `json:"content_type"`
			Headers      map[string]string `json:"headers"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(raw, &messages))
	require.Len(t, messages, len(expected))
	for i, msg := range messages {
		m := expected[i]
		require.Equal(t, m.Config.Exchange, msg.Exchange)
		require.Equal(t, m.Config.RoutingKey, msg.RoutingKey)
		require.Equal(t, "base64", msg.Encoding)
		require.Equal(t, m.ActionID, msg.Properties.MessageID)
		require.Equal(t, 2, msg.Properties.DeliveryMode)
		require.Equal(t, "application/json", msg.Properties.ContentType)
		headers := msg.Properties.Headers
		require.Len(t, headers, 2)
		verifyBrokerPayload(t, m, msg.Payload, headers["signature"], headers["payload_digest"])
	}
}

// TestRabbitBroker 验证被动探测、真实发布确认及 mandatory 退回的分类和队列内容。
func TestRabbitBroker(t *testing.T) {
	item := testAttempt(biz.Rabbit, biz.Send)
	c := &item.m.Credential
	trust := newBrokerTrust(t)
	cert, key := trust.issue(t, item.m.Config.Host, x509.ExtKeyUsageServerAuth, false)
	const config = `listeners.tcp = none
listeners.ssl.default = 5671
ssl_options.cacertfile = /etc/rabbitmq/ca.crt
ssl_options.certfile = /etc/rabbitmq/broker.crt
ssl_options.keyfile = /etc/rabbitmq/broker.key
`
	ctr := startBroker(t, "rabbitmq:4.1.4-management-alpine", []string{"5671/tcp", "15672/tcp"},
		testcontainers.WithFiles(
			brokerFile("/etc/rabbitmq/conf.d/20-tls.conf", []byte(config)),
			brokerFile("/etc/rabbitmq/ca.crt", brokerPEM(trust.ca.Raw)),
			brokerFile("/etc/rabbitmq/broker.crt", cert),
			brokerFile("/etc/rabbitmq/broker.key", key)),
		testcontainers.WithEnv(map[string]string{
			"RABBITMQ_DEFAULT_USER":               c.Login,
			"RABBITMQ_DEFAULT_PASS":               string(c.Secret),
			"RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS": "+S 2:2 +A 4",
		}),
		testcontainers.WithWaitStrategyAndDeadline(90*time.Second,
			wait.ForLog("Server startup complete"),
			wait.ForListeningPort("15672/tcp").SkipInternalCheck(),
			wait.ForListeningPort("5671/tcp").SkipInternalCheck()))
	admin := rabbitManagement{mappedBroker(t, ctr, "15672/tcp"), c}
	admin.api(t, http.MethodPut, "exchanges/%2F/events",
		`{"type":"direct","durable":true,"auto_delete":false,"internal":false,"arguments":{}}`, http.StatusCreated)
	admin.api(t, http.MethodPut, "queues/%2F/cold",
		`{"durable":true,"auto_delete":false,"arguments":{}}`, http.StatusCreated)
	admin.api(t, http.MethodPost, "bindings/%2F/e/events/q/cold",
		`{"routing_key":"cooler.temperature","arguments":{}}`, http.StatusCreated)

	port := mappedBroker(t, ctr, "5671/tcp").withTLS(t, item, trust)
	missing := testAttempt(biz.Rabbit, biz.ProbeOnly)
	missing.m.Credential, missing.m.Config.Exchange = *c, "missing"
	_, err := missing.exchange(t.Context(), port.open(t))
	require.ErrorIs(t, err, errFrame)
	admin.api(t, http.MethodGet, "exchanges/%2F/missing", "", http.StatusNotFound)
	probe := testAttempt(biz.Rabbit, biz.ProbeOnly)
	probe.m.Credential = *c
	port.exchange(t, probe, biz.Confirmed, "EXCHANGE_VISIBLE")
	expired := testAttempt(biz.Rabbit, biz.Send)
	expired.m.Credential.Secret = c.Secret
	port.expireBeforeWrite(t, expired)

	duplicate := testAttempt(biz.Rabbit, biz.Send)
	duplicate.m, duplicate.allowed = item.m, item.allowed
	for _, a := range []*attempt{item, duplicate} {
		port.exchange(t, a, biz.Confirmed, "PUBLISH_CONFIRMED")
	}
	unroutable := testAttempt(biz.Rabbit, biz.Send)
	unroutable.m.Credential.Secret, unroutable.m.Config.RoutingKey = c.Secret, "unroutable"
	port.exchange(t, unroutable, biz.Rejected, "UNROUTABLE")

	rotated := testAttempt(biz.Rabbit, biz.Send)
	admin.api(t, http.MethodPut, "users/"+c.Login,
		`{"tags":"administrator","password":"`+string(rotated.m.Credential.Secret)+`"}`, http.StatusNoContent)
	admin.credentials = &rotated.m.Credential
	stale := testAttempt(biz.Rabbit, biz.Send)
	stale.m.Credential.Secret = c.Secret
	_, err = stale.exchange(t.Context(), port.open(t))
	require.ErrorIs(t, err, errAuth)
	require.False(t, stale.started.Load())
	port.loseReply(t, rotated)
	admin.assertQueue(t, item.m, duplicate.m, rotated.m)
}
