// Package sinkwire 在管理 RPC、内部单次签发和出站工作组间做显式类型转换。
// 凭据不在管理对象中，仅存在于只写请求和单次授权响应中。
package sinkwire

import (
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// Timestamp 省略未发生的时间。
func Timestamp(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

func instant(t *timestamppb.Timestamp) time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.AsTime()
}

func optional(s, prefix string) string {
	name := strings.TrimPrefix(s, prefix)
	if name == "UNSPECIFIED" {
		return ""
	}
	return name
}

// Destination 解析协议专属字段与投影。未知类型保留空协议，交由领域层拒绝。
func Destination(v *v1.SinkDestination) *biz.Destination {
	if v == nil {
		return nil
	}
	d := &biz.Destination{
		Host: v.GetHost(), Port: int(v.GetPort()), TLSProfile: v.GetTlsProfile(), SchemaRevision: v.GetSchemaRevision(),
		Serial:    v.GetDeliveryOrder() == v1.SinkDestination_DELIVERY_ORDER_SERIAL,
		BatchSize: int(v.GetBatchSize()), BatchWait: v.GetBatchWait().AsDuration(), RateLimit: int(v.GetRateLimit()),
		MaxInflight: int(v.GetMaxInflight()), RequestTimeout: v.GetRequestTimeout().AsDuration(),
		DedupMode:      optional(v.GetDedupMode().String(), "DEDUP_MODE_"),
		DedupRetention: v.GetDedupRetention().AsDuration(), VerificationID: v.GetVerificationId(),
	}
	if _, known := v1.SinkDestination_DeliveryOrder_name[int32(v.GetDeliveryOrder())]; !known {
		return nil
	}
	for _, x := range v.GetProjection() {
		if x == nil {
			return nil
		}
		d.Projection = append(d.Projection, biz.Projection{
			SourcePath: x.GetSourcePath(), OutputName: x.GetOutputName(), Precision: x.Precision, Unit: x.GetUnit(),
			ScalarType: optional(x.GetScalarType().String(), "SCALAR_TYPE_"), DefaultJSON: x.GetDefaultJson(),
			MissingPolicy: optional(x.GetMissingPolicy().String(), "MISSING_POLICY_"),
		})
	}
	decodeProtocol(v, d)
	return d
}

func decodeProtocol(v *v1.SinkDestination, d *biz.Destination) {
	switch x := v.GetProtocol().(type) {
	case *v1.SinkDestination_Webhook:
		d.Protocol = biz.Webhook
		d.Path = x.Webhook.GetPath()
	case *v1.SinkDestination_Kafka:
		d.Protocol = biz.Kafka
		d.Topic = x.Kafka.GetTopic()
		d.Brokers = x.Kafka.GetBrokers()
	case *v1.SinkDestination_Rabbit:
		d.Protocol = biz.Rabbit
		d.VHost = x.Rabbit.GetVhost()
		d.Exchange = x.Rabbit.GetExchange()
		d.RoutingKey = x.Rabbit.GetRoutingKey()
	case *v1.SinkDestination_Mqtt:
		d.Protocol = biz.MQTT
		d.Topic = x.Mqtt.GetTopic()
	case *v1.SinkDestination_Nats:
		d.Protocol = biz.NATS
		d.Stream = x.Nats.GetStream()
		d.Subject = x.Nats.GetSubject()
	case *v1.SinkDestination_Redis:
		d.Protocol = biz.Redis
		d.Prefix = x.Redis.GetPrefix()
	case *v1.SinkDestination_Postgresql:
		d.Protocol = biz.Postgres
		d.Database = x.Postgresql.GetDatabase()
		d.Table = x.Postgresql.GetTable()
	case *v1.SinkDestination_Mysql:
		d.Protocol = biz.MySQL
		d.Database = x.Mysql.GetDatabase()
		d.Table = x.Mysql.GetTable()
	case *v1.SinkDestination_Tdengine:
		d.Protocol = biz.TDengine
		d.Database = x.Tdengine.GetDatabase()
		d.Table = x.Tdengine.GetTable()
	case *v1.SinkDestination_Clickhouse:
		d.Protocol = biz.ClickHouse
		d.Database = x.Clickhouse.GetDatabase()
		d.Table = x.Clickhouse.GetTable()
	case *v1.SinkDestination_Elasticsearch:
		d.Protocol = biz.Elastic
		d.Index = x.Elasticsearch.GetIndex()
	case *v1.SinkDestination_Influx:
		d.Protocol = biz.Influx
		d.Org = x.Influx.GetOrg()
		d.Bucket = x.Influx.GetBucket()
		d.Measurement = x.Influx.GetMeasurement()
	case *v1.SinkDestination_Archive:
		d.Protocol = biz.S3
		d.Region = x.Archive.GetRegion()
		d.Bucket = x.Archive.GetBucket()
		d.Prefix = x.Archive.GetPrefix()
		d.ProbeKey = x.Archive.GetProbeKey()
	}
}

// ToDestination 仅返回已校验、规格化的目标。
func ToDestination(d *biz.Destination) *v1.SinkDestination {
	if d == nil {
		return nil
	}
	v := &v1.SinkDestination{
		Host: d.Host, Port: bound(d.Port), TlsProfile: d.TLSProfile, SchemaRevision: d.SchemaRevision,
		DeliveryOrder: v1.SinkDestination_DELIVERY_ORDER_CONCURRENT,
		BatchSize:     bound(d.BatchSize), BatchWait: durationpb.New(d.BatchWait), RateLimit: bound(d.RateLimit),
		MaxInflight: bound(d.MaxInflight), RequestTimeout: durationpb.New(d.RequestTimeout),
		DedupMode:      v1.SinkDestination_DedupMode(v1.SinkDestination_DedupMode_value["DEDUP_MODE_"+d.DedupMode]),
		DedupRetention: durationpb.New(d.DedupRetention), VerificationId: d.VerificationID,
	}
	if d.Serial {
		v.DeliveryOrder = v1.SinkDestination_DELIVERY_ORDER_SERIAL
	}
	for _, x := range d.Projection {
		scalar := v1.SinkProjection_ScalarType_value["SCALAR_TYPE_"+x.ScalarType]
		missing := v1.SinkProjection_MissingPolicy_value["MISSING_POLICY_"+x.MissingPolicy]
		v.Projection = append(v.Projection, &v1.SinkProjection{
			SourcePath: x.SourcePath, OutputName: x.OutputName, Precision: x.Precision, Unit: x.Unit,
			ScalarType:    v1.SinkProjection_ScalarType(scalar),
			DefaultJson:   x.DefaultJSON,
			MissingPolicy: v1.SinkProjection_MissingPolicy(missing),
		})
	}
	encodeProtocol(v, d)
	return v
}

func bound(n int) int32 {
	if n < 0 || n > 65535 {
		return 0
	}
	return int32(n)
}

func encodeProtocol(v *v1.SinkDestination, d *biz.Destination) {
	switch d.Protocol {
	case biz.Webhook:
		v.Protocol = &v1.SinkDestination_Webhook{Webhook: &v1.SinkWebhook{
			Path: d.Path,
		}}
	case biz.Kafka:
		v.Protocol = &v1.SinkDestination_Kafka{Kafka: &v1.SinkKafka{
			Topic:   d.Topic,
			Brokers: d.Brokers,
		}}
	case biz.Rabbit:
		v.Protocol = &v1.SinkDestination_Rabbit{Rabbit: &v1.SinkRabbit{
			Vhost:      d.VHost,
			Exchange:   d.Exchange,
			RoutingKey: d.RoutingKey,
		}}
	case biz.MQTT:
		v.Protocol = &v1.SinkDestination_Mqtt{Mqtt: &v1.SinkMqtt{
			Topic: d.Topic,
		}}
	case biz.NATS:
		v.Protocol = &v1.SinkDestination_Nats{Nats: &v1.SinkNats{
			Stream:  d.Stream,
			Subject: d.Subject,
		}}
	case biz.Redis:
		v.Protocol = &v1.SinkDestination_Redis{Redis: &v1.SinkRedis{
			Prefix: d.Prefix,
		}}
	case biz.Postgres:
		v.Protocol = &v1.SinkDestination_Postgresql{Postgresql: &v1.SinkTable{
			Database: d.Database,
			Table:    d.Table,
		}}
	case biz.MySQL:
		v.Protocol = &v1.SinkDestination_Mysql{Mysql: &v1.SinkTable{
			Database: d.Database,
			Table:    d.Table,
		}}
	case biz.TDengine:
		v.Protocol = &v1.SinkDestination_Tdengine{Tdengine: &v1.SinkTable{
			Database: d.Database,
			Table:    d.Table,
		}}
	case biz.ClickHouse:
		v.Protocol = &v1.SinkDestination_Clickhouse{Clickhouse: &v1.SinkTable{
			Database: d.Database,
			Table:    d.Table,
		}}
	case biz.Elastic:
		v.Protocol = &v1.SinkDestination_Elasticsearch{Elasticsearch: &v1.SinkSearch{
			Index: d.Index,
		}}
	case biz.Influx:
		v.Protocol = &v1.SinkDestination_Influx{Influx: &v1.SinkInflux{
			Org:         d.Org,
			Bucket:      d.Bucket,
			Measurement: d.Measurement,
		}}
	case biz.S3:
		v.Protocol = &v1.SinkDestination_Archive{Archive: &v1.SinkArchive{
			Region:   d.Region,
			Bucket:   d.Bucket,
			Prefix:   d.Prefix,
			ProbeKey: d.ProbeKey,
		}}
	}
}
