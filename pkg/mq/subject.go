package mq

import (
	"errors"
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
)

// 设备事件类型（iot.evt 的 {type} 段，MQ §4）。req.<name> 由 RequestEventType 构造。
const (
	EventTypeProp     = "prop"
	EventTypeEvent    = "event"
	EventTypeStatus   = "status"
	EventTypeReply    = "reply"
	EventTypeDelivery = "delivery"
	EventTypeLog      = "log"
	EventTypeOTA      = "ota"
	EventTypeJob      = "job"
	EventTypeShadow   = "shadow"
	EventTypeTopo     = "topo"
	EventTypeLoc      = "loc"
	EventTypeRaw      = "raw"
	EventTypeCmd      = "cmd"
	EventTypeAlarm    = "alarm"
	EventTypeGeofence = "geofence"
)

var knownEventTypes = map[string]bool{
	EventTypeProp: true, EventTypeEvent: true, EventTypeStatus: true, EventTypeReply: true,
	EventTypeOTA: true, EventTypeJob: true, EventTypeShadow: true, EventTypeTopo: true,
	EventTypeLoc: true, EventTypeRaw: true, EventTypeCmd: true, EventTypeAlarm: true,
	EventTypeGeofence: true, EventTypeDelivery: true, EventTypeLog: true,
}

// RequestEventType 返回设备请求类事件类型 req.<name>（占两个 token）。
func RequestEventType(name string) string { return "req." + name }

// ValidEventType 判断 iot.evt 的 {type} 段是否合法：标准类型之一，或 req.<name>。
func ValidEventType(typ string) bool {
	if knownEventTypes[typ] {
		return true
	}
	name, ok := strings.CutPrefix(typ, "req.")
	return ok && validToken(name)
}

// Partition 返回设备所属分区号 p = fnv1a32(deviceID 的 16 字节) % partitions（MQ-16）。
//
// 算法上线后不得更改：所有生产者（connector、video、device）都必须调用本函数。
// partitions 小于等于 1 时恒返回 0。
func Partition(deviceID uuid.UUID, partitions int) int {
	if partitions <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write(deviceID[:])                // hash.Hash 的 Write 不会返回错误
	return int(h.Sum32() % uint32(partitions)) //nolint:gosec // partitions 已限定为正数且不超过 1024
}

// UplinkSubject 返回上行原始消息 subject：iot.up.{p}。
func UplinkSubject(p int) string { return "iot.up." + strconv.Itoa(p) }

// UplinkSimSubject 返回在线调试的模拟上行 subject：iot.up.{p}.sim。
func UplinkSimSubject(p int) string { return UplinkSubject(p) + ".sim" }

// ScriptRetrySubject 返回指定脚本池的延后处理 subject，模拟信封带独立的 .sim 后缀。
func ScriptRetrySubject(pool string, sim bool) string {
	subject := "iot.scriptretry." + pool
	if sim {
		return subject + ".sim"
	}
	return subject
}

// TelemetryRawSubject 返回遥测原始日志 subject：iot.telraw.{p}。
func TelemetryRawSubject(p int) string { return "iot.telraw." + strconv.Itoa(p) }

// TelemetrySubject 返回遥测标准化日志 subject：iot.telstd.{p}。
func TelemetrySubject(p int) string { return "iot.telstd." + strconv.Itoa(p) }

// TelemetryRetrySubject 返回读者的重试 subject：iot.telretry.{reader}.{p}。
func TelemetryRetrySubject(reader string, p int) string {
	return "iot.telretry." + reader + "." + strconv.Itoa(p)
}

// TelemetryRetryFilter 返回一个读者全部分区的重试过滤：iot.telretry.{reader}.*。
func TelemetryRetryFilter(reader string) string { return "iot.telretry." + reader + ".*" }

// TimerSubject 返回到期定时器的投递 subject：timer.{svc}.{kind}。
func TimerSubject(svc, kind string) string { return "timer." + svc + "." + kind }

// EventSubject 返回标准化事件 subject：iot.evt.{p}.{type}.{tenant}.{pid}；ID 使用 32 位紧凑形式（MQ-15）。
func EventSubject(p int, typ string, tenantID, productID uuid.UUID) string {
	return "iot.evt." + strconv.Itoa(p) + "." + typ + "." + idgen.Compact(tenantID) + "." + idgen.Compact(productID)
}

// EventAddress 是已核对格式的 EVENTS 发布地址。消费端仍须核对头、载荷与实际来源分区。
type EventAddress struct {
	// Partition 是原发布分区，取值 0～1023，消费端按实际分区数复核。
	Partition int
	// Type 是事件类型，含请求的完整 req.<name>。
	Type string
	// TenantID 是主题中的租户 ID。
	TenantID uuid.UUID
	// ProductID 是主题中的产品 ID。
	ProductID uuid.UUID
}

// ParseEventSubject 解析 EventSubject 生成的发布地址。请求类型占两段，故从尾部读取租户与产品。
// 格式非法时不返回部分身份，死信重放等操作必须核实完整地址。
func ParseEventSubject(subject string) (EventAddress, bool) {
	addr, ok := parseEventSubject(subject)
	if !ok {
		return EventAddress{}, false
	}
	return addr, true
}

// EventGapScope 仅供定界覆盖缺口。产品段损坏时保留已核实的租户，覆盖该租户全部产品。
// 调用方还须核对消息头中的租户。不得用返回值授权、路由或重放消息。
func EventGapScope(subject string) (tenantID, productID uuid.UUID) {
	addr, _ := parseEventSubject(subject)
	return addr.TenantID, addr.ProductID
}

// parseEventSubject 仅当主题前缀、分区、类型与租户段均有效时才保留租户。
func parseEventSubject(subject string) (EventAddress, bool) {
	rest, ok := strings.CutPrefix(subject, "iot.evt.")
	if !ok {
		return EventAddress{}, false
	}
	token, rest, ok := strings.Cut(rest, ".")
	if !ok || len(token) > 4 {
		return EventAddress{}, false
	}
	p, err := strconv.Atoi(token)
	if err != nil || p < 0 || p >= 1024 || strconv.Itoa(p) != token {
		return EventAddress{}, false
	}
	rest, pid, ok := strings.CutLast(rest, ".")
	if !ok {
		return EventAddress{}, false
	}
	typ, tid, ok := strings.CutLast(rest, ".")
	if !ok || !ValidEventType(typ) {
		return EventAddress{}, false
	}
	tenant, ok := eventID(tid)
	if !ok {
		return EventAddress{}, false
	}
	product, ok := eventID(pid)
	if !ok {
		return EventAddress{TenantID: tenant}, false
	}
	return EventAddress{Partition: p, Type: typ, TenantID: tenant, ProductID: product}, true
}

func eventID(token string) (uuid.UUID, bool) {
	// FromCompact 也接受大写十六进制；MQ-15 只接受规范的小写形式。
	id, err := idgen.FromCompact(token)
	return id, err == nil && id.Version() == 7 && id.Variant() == uuid.RFC4122 && validToken(token)
}

// EventTypeFilter 返回按事件类型过滤全部分区与租户的 consumer 过滤 subject：iot.evt.*.{type}.>。
func EventTypeFilter(typ string) string { return "iot.evt.*." + typ + ".>" }

// TraceSubject 返回报文追踪 subject：iot.trace.{p}。
func TraceSubject(p int) string { return "iot.trace." + strconv.Itoa(p) }

// DomainSubject 返回领域事件 subject：dom.{svc}.{entity}.{action}。
func DomainSubject(svc, entity, action string) string {
	return "dom." + svc + "." + entity + "." + action
}

// TaskSubject 返回服务内部任务 subject：task.{svc}.{task}。
func TaskSubject(svc, task string) string { return "task." + svc + "." + task }

// NotifySubject 返回通知请求 subject：notify.{tenant}.{channel}。
func NotifySubject(tenantID uuid.UUID, channel string) string {
	return "notify." + idgen.Compact(tenantID) + "." + channel
}

// AuditSubject 返回业务审计 subject：audit.{svc}.{entity}.{action}。
func AuditSubject(svc, entity, action string) string {
	return "audit." + svc + "." + entity + "." + action
}

// SinkSubject 返回转发队列 subject：sink.{tenant}.{target}。
func SinkSubject(tenantID, targetID uuid.UUID) string {
	return "sink." + idgen.Compact(tenantID) + "." + idgen.Compact(targetID)
}

// SubSubject 返回托管订阅队列 subject：sub.{tenant}.{subscriptionId}。
func SubSubject(tenantID, subscriptionID uuid.UUID) string {
	return "sub." + idgen.Compact(tenantID) + "." + idgen.Compact(subscriptionID)
}

// DLQSubject 返回死信 subject：dlq.{svc}.{consumer}。
func DLQSubject(svc, consumer string) string { return "dlq." + svc + "." + consumer }

// DownSubject 返回下行请求-应答 subject（core）：iot.down.{node}。
func DownSubject(node string) string { return "iot.down." + node }

// NodeControlSubject 返回节点控制 subject（core）：iot.node.{node}.ctl。
func NodeControlSubject(node string) string { return "iot.node." + node + ".ctl" }

// RPCReplySubject 返回同步调用应答 subject（core）：iot.rpc.reply.{mid}。
func RPCReplySubject(mid uuid.UUID) string { return "iot.rpc.reply." + idgen.Compact(mid) }

// RealtimeSubject 返回实时推送 subject（core）：rt.{tenant}.{type}。
func RealtimeSubject(tenantID uuid.UUID, typ string) string {
	return "rt." + idgen.Compact(tenantID) + "." + typ
}

// RealtimeFilter 返回一个租户全部实时更新的订阅 subject：rt.{tenant}.>。
func RealtimeFilter(tenantID uuid.UUID) string { return RealtimeSubject(tenantID, ">") }

// ErrInvalidSubject 表示 subject 不符合 MQ-13（小写、token 只含 [a-z0-9_-]，发布时不得含通配符）。
var ErrInvalidSubject = errors.New("mq: 非法的 subject")

// ValidateSubject 校验发布用 subject：非空，token 以 . 分隔，只含小写字母、数字、_ 与 -（MQ-13、MQ-18）。
func ValidateSubject(subject string) error {
	if subject == "" {
		return fmt.Errorf("%w: 为空", ErrInvalidSubject)
	}
	for tok := range strings.SplitSeq(subject, ".") {
		if !validToken(tok) {
			return fmt.Errorf("%w: %q 的 token %q 不合规", ErrInvalidSubject, subject, tok)
		}
	}
	return nil
}

// ValidateFilter 校验订阅或 consumer 过滤 subject：允许 * 作为整个 token、> 作为最后一个 token。
func ValidateFilter(filter string) error {
	if filter == "" {
		return fmt.Errorf("%w: 过滤 subject 为空", ErrInvalidSubject)
	}
	toks := strings.Split(filter, ".")
	for i, tok := range toks {
		switch {
		case tok == "*":
		case tok == ">" && i == len(toks)-1:
		case validToken(tok):
		default:
			return fmt.Errorf("%w: 过滤 subject %q 的 token %q 不合规", ErrInvalidSubject, filter, tok)
		}
	}
	return nil
}

// validToken 判断 token 是否只含 [a-z0-9_-] 且非空。
func validToken(tok string) bool {
	if tok == "" {
		return false
	}
	for i := range len(tok) {
		c := tok[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

// streamFamily 根据 subject 前缀返回所属 stream 族（不含分区号），用作低基数的指标标签。
func streamFamily(subject string) string {
	switch {
	case strings.HasPrefix(subject, "iot.up."):
		return "UPLINK"
	case strings.HasPrefix(subject, "iot.scriptretry."):
		return StreamScriptRetry
	case strings.HasPrefix(subject, "timer."):
		return StreamTimers
	case strings.HasPrefix(subject, "iot.evt."):
		return "EVENTS"
	case strings.HasPrefix(subject, "iot.trace."):
		return "TRACE"
	case strings.HasPrefix(subject, "dom."):
		return "DOMAIN"
	case strings.HasPrefix(subject, "task."):
		return "TASKS"
	case strings.HasPrefix(subject, "notify."):
		return "NOTIFY"
	case strings.HasPrefix(subject, "audit."):
		return "AUDIT"
	case strings.HasPrefix(subject, "sink."):
		return "SINK"
	case strings.HasPrefix(subject, "sub."):
		return "SUB"
	case strings.HasPrefix(subject, "dlq."):
		return "DLQ"
	default:
		return deliveryFamily(subject)
	}
}

func deliveryFamily(subject string) string {
	switch {
	case strings.HasPrefix(subject, "ingest.receipt."):
		return StreamIngestReceipts
	case strings.HasPrefix(subject, "iot.telraw."):
		return StreamTelemetryRaw
	case strings.HasPrefix(subject, "iot.telstd."):
		return StreamTelemetry
	case strings.HasPrefix(subject, "iot.telretry."):
		return StreamTelemetryRetry
	case strings.HasPrefix(subject, "rule.exec."):
		return StreamRuleExec
	case strings.HasPrefix(subject, "iot.down."), strings.HasPrefix(subject, "iot.node."),
		strings.HasPrefix(subject, "iot.rpc."), strings.HasPrefix(subject, "rt."):
		return "core"
	default:
		return "other"
	}
}

// NotifyRequestFilter 返回通知接管的精确过滤，排除非请求消息。
func NotifyRequestFilter() string { return "notify.*.request" }

// EventsFilter 返回每个 EVENTS 分区全量兴趣的过滤。
func EventsFilter() string { return "iot.evt.*.>" }

// RuleExecFilter 返回各租户执行修订归档的过滤。
func RuleExecFilter() string { return "rule.exec.*" }

// IngestReceiptFilter 返回原分区及共享脚本重试流的处理凭证过滤。
func IngestReceiptFilter() string { return "ingest.receipt.*" }

// SinkFilter 返回转发组的消费过滤，组成员边界由对应流和授权共同限定。
func SinkFilter() string { return "sink.>" }

// SubFilter 返回托管订阅索引的消费过滤。
func SubFilter() string { return "sub.>" }
