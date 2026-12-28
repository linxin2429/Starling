//go:build integration

package send

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/linxin2429/Starling/pkg/egress"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

const (
	kafkaPrimary = "primary.kafka.test"
	kafkaReplica = "secondary.kafka.test"
	kafkaSingle  = "single-replica"
)

// 单个 KRaft 控制器和两个代理在同一条测试专用桥接网络上。业务分区必须形成两个同步副本。
func kafkaCluster(t *testing.T, trust brokerTrust) brokerPort {
	t.Helper()
	nw, err := network.New(t.Context())
	testcontainers.CleanupNetwork(t, nw)
	require.NoError(t, err)
	id := make([]byte, 16)
	_, err = rand.Read(id)
	require.NoError(t, err)
	cluster := base64.RawURLEncoding.EncodeToString(id)
	var primary testcontainers.Container
	for _, host := range []string{kafkaPrimary, kafkaReplica} {
		env := map[string]string{
			"CLUSTER_ID":                                     cluster,
			"KAFKA_NODE_ID":                                  "2",
			"KAFKA_PROCESS_ROLES":                            "broker",
			"KAFKA_LISTENERS":                                "PLAINTEXT://:9092,SINK://:9093",
			"KAFKA_ADVERTISED_LISTENERS":                     "PLAINTEXT://" + host + ":9092,SINK://" + host + ":9093",
			"KAFKA_INTER_BROKER_LISTENER_NAME":               "PLAINTEXT",
			"KAFKA_CONTROLLER_LISTENER_NAMES":                "CONTROLLER",
			"KAFKA_CONTROLLER_QUORUM_VOTERS":                 "1@" + kafkaPrimary + ":9094",
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,SINK:SSL",
			"KAFKA_SSL_KEYSTORE_TYPE":                        "PEM",
			"KAFKA_SSL_TRUSTSTORE_TYPE":                      "PEM",
			"KAFKA_SSL_KEYSTORE_LOCATION":                    "/etc/kafka/secrets/broker.pem",
			"KAFKA_SSL_TRUSTSTORE_LOCATION":                  "/etc/kafka/secrets/ca.pem",
			"KAFKA_SSL_CLIENT_AUTH":                          "required",
			"KAFKA_AUTO_CREATE_TOPICS_ENABLE":                "false",
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         "2",
			"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "2",
			"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            "2",
			"KAFKA_MIN_INSYNC_REPLICAS":                      "2",
			"KAFKA_HEAP_OPTS":                                "-Xms128m -Xmx256m",
			"KAFKA_JVM_PERFORMANCE_OPTS":                     "-XX:ActiveProcessorCount=2",
		}
		if host == kafkaPrimary {
			env["KAFKA_NODE_ID"] = "1"
			env["KAFKA_PROCESS_ROLES"] = "broker,controller"
			env["KAFKA_LISTENERS"] += ",CONTROLLER://:9094"
		}
		cert, key := trust.issue(t, host, x509.ExtKeyUsageServerAuth, false)
		ctr := startBroker(t, "apache/kafka:3.9.1", []string{"9093/tcp"},
			network.WithNetwork([]string{host}, nw), testcontainers.WithEnv(env),
			testcontainers.WithFiles(
				brokerFile("/etc/kafka/secrets/broker.pem", append(key, cert...)),
				brokerFile("/etc/kafka/secrets/ca.pem", brokerPEM(trust.ca.Raw))),
			testcontainers.WithWaitStrategyAndDeadline(90*time.Second,
				wait.ForLog("Kafka Server started"),
				wait.ForListeningPort("9093/tcp").SkipInternalCheck()))
		if host == kafkaPrimary {
			primary = ctr
		}
	}
	return mappedBroker(t, primary, "9093/tcp")
}

func createKafkaTopics(t *testing.T, port brokerPort, topic string) {
	t.Helper()
	admin := port.open(t)
	// 等待控制器向首节点发布完整代理名单，再为分区 0 明确指定首选主节点。
	require.Eventually(t, func() bool {
		req := &kmsg.MetadataRequest{Version: 8, Topics: []kmsg.MetadataRequestTopic{}}
		var meta kmsg.MetadataResponse
		return kafkaRequest(admin, 1, req, &meta) == nil && len(meta.Brokers) == 2
	}, 10*time.Second, 100*time.Millisecond)

	req := &kmsg.CreateTopicsRequest{
		Version: 4, TimeoutMillis: 5000,
		Topics: []kmsg.CreateTopicsRequestTopic{{
			Topic: topic, NumPartitions: -1, ReplicationFactor: -1,
			ReplicaAssignment: []kmsg.CreateTopicsRequestTopicReplicaAssignment{{Partition: 0, Replicas: []int32{1, 2}}},
			Configs:           []kmsg.CreateTopicsRequestTopicConfig{{Name: "max.message.bytes", Value: new("1024")}},
		}, {
			// 此主题在代理端允许单副本写入，用于核对发送端自行拦截同步副本不足。
			Topic: kafkaSingle, NumPartitions: -1, ReplicationFactor: -1,
			ReplicaAssignment: []kmsg.CreateTopicsRequestTopicReplicaAssignment{{Partition: 0, Replicas: []int32{1}}},
			Configs:           []kmsg.CreateTopicsRequestTopicConfig{{Name: "min.insync.replicas", Value: new("1")}},
		}},
	}
	var result kmsg.CreateTopicsResponse
	require.NoError(t, kafkaRequest(admin, 2, req, &result))
	require.Len(t, result.Topics, len(req.Topics))
	for i := range result.Topics {
		require.Zero(t, result.Topics[i].ErrorCode)
	}
	for i := range req.Topics {
		target := &req.Topics[i]
		observer := port.open(t)
		require.Eventually(t, func() bool {
			query := &kmsg.MetadataRequest{Version: 8, Topics: []kmsg.MetadataRequestTopic{{Topic: &target.Topic}}}
			var meta kmsg.MetadataResponse
			if kafkaRequest(observer, 3, query, &meta) != nil || len(meta.Topics) != 1 || len(meta.Topics[0].Partitions) != 1 {
				return false
			}
			p := meta.Topics[0].Partitions[0]
			return p.ErrorCode == 0 && p.Leader == 1 && len(p.ISR) == len(target.ReplicaAssignment[0].Replicas)
		}, 10*time.Second, 100*time.Millisecond)
	}

	// KRaft 可在 ISR 已可见后仍返回 COORDINATOR_LOAD_IN_PROGRESS。
	// 仅在集群准备阶段确认生产者 ID 可分配，业务投递按单次调用断言。
	producers := port.open(t)
	initProducer := kmsg.NewInitProducerIDRequest()
	initProducer.Version = 4
	require.Eventually(t, func() bool {
		var initResp kmsg.InitProducerIDResponse
		return kafkaRequest(producers, 4, &initProducer, &initResp) == nil &&
			initResp.ErrorCode == 0 && initResp.ProducerID >= 0 && initResp.ProducerEpoch >= 0
	}, 10*time.Second, 100*time.Millisecond)
}

func assertKafkaLog(t *testing.T, port brokerPort, topic string, expected ...*biz.Material) {
	t.Helper()
	// 以消费者身份只读取已提交的记录。即使发送端未收到确认，已提交的消息也应占用偏移量。
	req := kmsg.NewFetchRequest()
	req.Version, req.MaxBytes, req.MaxWaitMillis = 6, 64<<10, 1000
	req.IsolationLevel = 1
	partition := kmsg.NewFetchRequestTopicPartition()
	partition.PartitionMaxBytes = req.MaxBytes
	req.Topics = []kmsg.FetchRequestTopic{{Topic: topic, Partitions: []kmsg.FetchRequestTopicPartition{partition}}}
	var result kmsg.FetchResponse
	require.NoError(t, kafkaRequest(port.open(t), 4, &req, &result))
	require.Len(t, result.Topics, 1)
	require.Equal(t, topic, result.Topics[0].Topic)
	require.Len(t, result.Topics[0].Partitions, 1)
	p := result.Topics[0].Partitions[0]
	require.Zero(t, p.Partition)
	require.Zero(t, p.ErrorCode)
	require.Equal(t, int64(len(expected)), p.HighWatermark)
	require.Equal(t, int64(len(expected)), p.LastStableOffset)
	raw := p.RecordBatches
	for offset, m := range expected {
		require.GreaterOrEqual(t, len(raw), 12)
		n := 12 + int(binary.BigEndian.Uint32(raw[8:12]))
		require.GreaterOrEqual(t, len(raw), n)
		var batch kmsg.RecordBatch
		require.NoError(t, batch.ReadFrom(raw[:n]))
		require.Equal(t, int64(offset), batch.FirstOffset)
		require.Equal(t, m.EventTime.UnixMilli(), batch.FirstTimestamp)
		require.Equal(t, int32(1), batch.NumRecords)
		require.GreaterOrEqual(t, batch.ProducerID, int64(0))
		var record kmsg.Record
		require.NoError(t, record.ReadFrom(batch.Records))
		require.Equal(t, m.PartitionKey[:], record.Key)
		headers := make(map[string]string)
		for _, h := range record.Headers {
			require.NotContains(t, headers, h.Key)
			headers[h.Key] = string(h.Value)
		}
		require.Len(t, headers, 3)
		require.Equal(t, m.ActionID, headers["messageId"])
		verifyBrokerPayload(t, m, record.Value, headers["signature"], headers["payloadDigest"])
		raw = raw[n:]
	}
	require.Empty(t, raw)
}

// TestKafkaBroker 核对实际 ISR、探测、双副本确认、重投键及超限拒绝。
func TestKafkaBroker(t *testing.T) {
	trust := newBrokerTrust(t)
	port := kafkaCluster(t, trust)
	cert, key := trust.issue(t, "publisher.kafka.test", x509.ExtKeyUsageClientAuth, false)
	makeAttempt := func(purpose string) *attempt {
		a := testAttempt(biz.Kafka, purpose)
		d := &a.m.Config
		d.Host, d.Brokers = kafkaPrimary, []string{kafkaReplica}
		a.m.Credential.Chain, a.m.Credential.Secret = cert, key
		return a
	}
	item := makeAttempt(biz.Send)
	port = port.withTLS(t, item, trust)
	createKafkaTopics(t, port, item.m.Config.Topic)
	send := func(a *attempt) biz.Outcome {
		client := port.withTLS(t, a, trust)
		return a.kafkaSession(t.Context(), client.open(t))
	}
	blocked := makeAttempt(biz.Send)
	blocked.m.Config.Brokers = nil
	require.Equal(t, biz.PolicyBlocked, send(blocked).Kind)
	require.False(t, blocked.started.Load())
	single := makeAttempt(biz.Send)
	single.m.Config.Topic = kafkaSingle
	require.Equal(t, biz.Retryable, send(single).Kind)
	require.False(t, single.started.Load())
	assertKafkaLog(t, port, kafkaSingle)
	probe := makeAttempt(biz.ProbeOnly)
	require.Equal(t, biz.Outcome{Kind: biz.Confirmed, Reason: "TOPIC_VISIBLE"}, send(probe))
	expired := makeAttempt(biz.Send)
	port.withTLS(t, expired, trust).expireBeforeWrite(t, expired)

	duplicate := makeAttempt(biz.Send)
	duplicate.m, duplicate.allowed = item.m, item.allowed
	for _, a := range []*attempt{item, duplicate} {
		o := send(a)
		require.Equal(t, biz.Confirmed, o.Kind, o.Reason)
		require.Equal(t, "OFFSET_COMMITTED", o.Reason)
		require.NotZero(t, o.Evidence)
		require.True(t, a.started.Load())
	}
	// 超过目标主题的 1 KiB 限额，仍低于转发服务的载荷上限，检验代理给出的明确拒绝。
	oversized := makeAttempt(biz.Send)
	m := oversized.m
	m.Payload = []byte(`{"value":"` + strings.Repeat("a", 2048) + `"}`)
	m.Size = int32(len(m.Payload))
	m.Digest = sha256.Sum256(m.Payload)
	m.Signature = egress.Sign(m.Credential.SigningKey, m.EventTime, m.Payload)
	require.Equal(t, biz.Outcome{Kind: biz.Rejected, Reason: "PRODUCE_REJECTED"}, send(oversized))
	require.True(t, oversized.started.Load())
	// 测试客户端轮换。TLS 1.2 在握手返回前可确定服务端已拒绝过期叶证书。
	stale := makeAttempt(biz.Send)
	stale.m.Credential.Chain, stale.m.Credential.Secret = trust.issue(t, "publisher.kafka.test", x509.ExtKeyUsageClientAuth, true)
	invalid := port.withTLS(t, stale, trust).tls
	invalid.MaxVersion = tls.VersionTLS12
	requested := false
	leaf := invalid.GetClientCertificate
	invalid.GetClientCertificate = func(c *tls.CertificateRequestInfo) (*tls.Certificate, error) {
		requested = true
		return leaf(c)
	}
	require.Error(t, tls.Client(port.dial(t), invalid).HandshakeContext(t.Context()))
	require.True(t, requested)
	require.False(t, stale.started.Load())
	rotated := makeAttempt(biz.Send)
	rotated.m.Credential.Chain, rotated.m.Credential.Secret = trust.issue(t, "publisher.kafka.test", x509.ExtKeyUsageClientAuth, false)
	fresh := port.withTLS(t, rotated, trust)
	fresh.tls.MaxVersion = tls.VersionTLS12
	fresh.loseReply(t, rotated)
	assertKafkaLog(t, port, item.m.Config.Topic, item.m, duplicate.m, rotated.m)
}
