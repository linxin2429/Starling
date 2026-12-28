package sink

import (
	"cmp"
	"regexp"
	"slices"
	"strings"
	"time"
)

// 允许的目标协议。与运维清单固定名称对应。
const (
	Webhook    = "webhook"
	Kafka      = "kafka"
	Rabbit     = "rabbit"
	MQTT       = "mqtt"
	NATS       = "nats"
	Redis      = "redis"
	Postgres   = "postgresql"
	MySQL      = "mysql"
	TDengine   = "tdengine"
	ClickHouse = "clickhouse"
	Elastic    = "elasticsearch"
	Influx     = "influx"
	S3         = "archive"
)

// 目标对未确认写入的保护能力。
const (
	NoDedup     = "NONE"
	Receiver    = "RECEIVER"
	Conditional = "CONDITIONAL"
)

// Destination 是一份已固定协议和资源的目标配置。每种协议只使用所属字段。
type Destination struct {
	Protocol, Host, TLSProfile                        string
	Port                                              int
	Path, Topic, VHost, Exchange, RoutingKey          string
	Stream, Subject, Prefix, Database, Table          string
	Index, Org, Bucket, Measurement, Region, ProbeKey string
	Brokers                                           []string
	SchemaRevision                                    int64
	Serial                                            bool
	BatchSize, RateLimit, MaxInflight                 int
	BatchWait                                         time.Duration
	RequestTimeout                                    time.Duration
	DedupMode, VerificationID                         string
	DedupRetention                                    time.Duration
	Projection                                        []Projection
}

// PortFor 返回固定目标端口。未登记协议不参与默认 HTTPS 路由。
func PortFor(protocol string) int {
	switch protocol {
	case Webhook, TDengine, ClickHouse, Elastic, Influx, S3:
		return 443
	case Kafka:
		return 9093
	case Rabbit:
		return 5671
	case MQTT:
		return 8883
	case NATS:
		return 4222
	case Redis:
		return 6380
	case Postgres:
		return 5432
	case MySQL:
		return 3306
	default:
		return 0
	}
}

// Resource 是运维审批的资源键。构成键的字段均在 Validate 中排除歧义分隔符。
func (d *Destination) Resource() string {
	switch d.Protocol {
	case Webhook:
		return d.Path
	case Kafka, MQTT:
		return d.Topic
	case Rabbit:
		return d.VHost + ":" + d.Exchange + ":" + d.RoutingKey
	case NATS:
		return d.Stream + ":" + d.Subject
	case Redis:
		return d.Prefix
	case Postgres, MySQL, TDengine, ClickHouse:
		return d.Database + "." + d.Table
	case Elastic:
		return d.Index
	case Influx:
		return d.Org + "/" + d.Bucket + "/" + d.Measurement
	case S3:
		return d.Region + "/" + d.Bucket + "/" + d.Prefix + ":" + d.ProbeKey
	default:
		return ""
	}
}

// Normalize 将协议边界允许的缺省值解析为实际固定上限。
func (d *Destination) Normalize() {
	d.TLSProfile = cmp.Or(d.TLSProfile, "system")
	d.DedupMode = cmp.Or(d.DedupMode, NoDedup)
	d.BatchSize = cmp.Or(d.BatchSize, 1)
	d.RateLimit = cmp.Or(d.RateLimit, 25)
	d.RequestTimeout = cmp.Or(d.RequestTimeout, 5*time.Second)
	if d.Serial {
		d.MaxInflight = cmp.Or(d.MaxInflight, 1)
	} else {
		d.MaxInflight = cmp.Or(d.MaxInflight, 8)
	}
}

// Validate 在保存、签发和实际发送时校验同一组字段，所有未知配置拒绝使用。
func (d *Destination) Validate() error {
	if d.Host == "" || d.Port <= 0 || d.Port != PortFor(d.Protocol) || d.TLSProfile != "system" || !d.validResource() {
		return ErrEndpoint.WithMetadata("field", "destination.protocol")
	}
	if d.SchemaRevision <= 0 || !d.validBounds() || !d.ValidDedup() {
		return ErrEndpoint.WithMetadata("field", "destination.delivery")
	}
	return validateProjection(d.Projection)
}

func (d *Destination) validBounds() bool {
	if d.MaxInflight < 1 || d.MaxInflight > 8 || d.RateLimit < 1 || d.RateLimit > 25 {
		return false
	}
	if d.BatchWait < 0 || d.BatchWait > 10*time.Millisecond ||
		d.RequestTimeout <= 0 || d.RequestTimeout > 5*time.Second {
		return false
	}
	if d.Serial && d.MaxInflight != 1 {
		return false
	}
	return d.BatchSize >= 1 && d.BatchSize <= d.batchLimit()
}

func (d *Destination) batchLimit() int {
	if d.Serial {
		return 1
	}
	switch d.Protocol {
	case Kafka, ClickHouse, Elastic:
		return 64
	case Rabbit, NATS, Redis, Postgres, MySQL:
		return 32
	case MQTT:
		return 16
	default:
		return 1
	}
}

// ValidDedup 检查目标宣称的去重能力能否在该协议上成立，执行前还要比对运维实测记录。
func (d *Destination) ValidDedup() bool {
	switch d.DedupMode {
	case NoDedup:
		return d.Protocol != S3 && d.DedupRetention == 0
	case Conditional:
		if !slices.Contains([]string{Redis, Postgres, MySQL, Elastic, S3}, d.Protocol) {
			return false
		}
	case Receiver:
		if d.Protocol == S3 {
			return false
		}
	default:
		return false
	}
	return d.DedupRetention >= 30*24*time.Hour && d.DedupRetention <= 365*24*time.Hour && d.VerificationID != ""
}

// Queryable 表示允许按原始唯一键核对目标。无可靠查询语义的协议保持未知。
func (d *Destination) Queryable() bool {
	switch d.Protocol {
	case Redis, Postgres, MySQL, TDengine, Elastic, S3:
		return true
	default:
		return false
	}
}

var (
	identifier   = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,62}$`)
	resourceName = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$`)
	topicName    = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]{0,248}$`)
	pathSegment  = regexp.MustCompile(`^[A-Za-z0-9_~.-]+$`)
	prefixName   = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.:-]{0,127}$`)
	indexName    = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,127}$`)
	bucketName   = regexp.MustCompile(`^[a-z][a-z0-9-]{1,61}[a-z0-9]$`)
)

func validPath(p string) bool {
	for v := range strings.SplitSeq(p, "/") {
		if v == "." || v == ".." || !pathSegment.MatchString(v) {
			return false
		}
	}
	return len(p) <= 512
}

func (d *Destination) validResource() bool {
	switch d.Protocol {
	case Webhook:
		return webhookPath(d.Path)
	case Kafka:
		return topicName.MatchString(d.Topic) && len(d.Brokers) <= 7 && !slices.Contains(d.Brokers, d.Host)
	case Rabbit:
		return (d.VHost == "/" || resourceName.MatchString(d.VHost)) &&
			resourceName.MatchString(d.Exchange) && resourceName.MatchString(d.RoutingKey)
	case MQTT:
		return validPath(strings.TrimPrefix(d.Topic, "/"))
	case NATS:
		return resourceName.MatchString(d.Stream) && !strings.Contains(d.Stream, ".") && validSubject(d.Subject)
	default:
		return d.validStorage()
	}
}

func (d *Destination) validStorage() bool {
	switch d.Protocol {
	case Redis:
		return prefixName.MatchString(d.Prefix)
	case Postgres, MySQL, TDengine, ClickHouse:
		return identifier.MatchString(d.Database) && identifier.MatchString(d.Table)
	case Elastic:
		return indexName.MatchString(d.Index)
	case Influx:
		return resourceName.MatchString(d.Org) && resourceName.MatchString(d.Bucket) &&
			resourceName.MatchString(d.Measurement)
	case S3:
		return d.validArchive()
	default:
		return false
	}
}

func (d *Destination) validArchive() bool {
	return resourceName.MatchString(d.Region) && bucketName.MatchString(d.Bucket) &&
		validPath(d.Prefix) && validPath(d.ProbeKey) && strings.HasPrefix(d.ProbeKey, d.Prefix+"/")
}

func validSubject(s string) bool {
	if len(s) > 256 || strings.HasPrefix(strings.ToUpper(s), "_INBOX") {
		return false
	}
	for part := range strings.SplitSeq(s, ".") {
		if !resourceName.MatchString(part) {
			return false
		}
	}
	return true
}

func webhookPath(path string) bool {
	rest, ok := strings.CutPrefix(path, "/")
	return ok && (rest == "" || validPath(rest))
}

// MetricProtocol 返回固定指标标签，运维键与协议展示名称独立演进。
func (d *Destination) MetricProtocol() string {
	switch d.Protocol {
	case Webhook:
		return "https"
	case Rabbit:
		return "rabbitmq"
	case Influx:
		return "influxdb"
	case S3:
		return "s3"
	default:
		return d.Protocol
	}
}
