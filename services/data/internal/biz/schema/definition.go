package schema

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/tsl"
)

// 超级表名和固定表子表前缀均由服务控制。
const (
	TraceDatabase  = "iot_trace"
	OpsDatabase    = "iot_ops"
	RollupDatabase = "iot_rollup"
	RuleExec       = "rule_exec"
	RollupHour     = "rollup_1h"
	RollupDay      = "rollup_1d"
	Extension      = "prop_ext"
	Events         = "event"
	Status         = "status_log"
	Commands       = "cmd_log"
	DeviceLogs     = "device_log"
	JobLogs        = "job_log"
	OtaLogs        = "ota_log"
	Messages       = "msg_log"
	Connections    = "conn_log"
)

func deviceTables() []string {
	return []string{Extension, Events, Status, Commands, DeviceLogs, JobLogs, OtaLogs}
}

// Column 保存平台类型名、可变宽度、复合主键标记与来源版本。
// 核对时 Kind 也可能是平台不允许的原始类型，如 NCHAR。
type Column struct {
	Name, Kind   string
	Width        int
	PrimaryKey   bool
	FirstVersion int64
}

// SQL 返回登记表和审计摘要中的类型名。
func (c Column) SQL() string {
	if c.Kind == "VARCHAR" || c.Kind == "VARBINARY" {
		return fmt.Sprintf("%s(%d)", c.Kind, c.Width)
	}
	return c.Kind
}

func col(name, kind string) Column       { return Column{Name: name, Kind: kind} }
func text(name string, width int) Column { return Column{Name: name, Kind: "VARCHAR", Width: width} }

// Tags 返回设备超级表的固定有序标签。
func Tags() []Column {
	return []Column{text("tenant_id", 32), text("product_id", 32), text("device_id", 32)}
}

// Target 唯一标识一次登记或补偿的对象，固定超级表的 Product 为空。
type Target struct {
	Database, Stable string
	Product          Key
}

// Tags 返回目标超级表的有序标签，执行归档按规则建子表。
func (t Target) Tags() []Column {
	if t.Stable == RuleExec {
		return []Column{text("tenant_id", 32), text("rule_id", 32)}
	}
	return Tags()
}

// Fixed 返回固定超级表的目标列，未知的超级表返回 nil。
func Fixed(stable string) []Column {
	base := []Column{col("ts", "TIMESTAMP"), {Name: "mid", Kind: "VARCHAR", Width: 32, PrimaryKey: true}}
	switch stable {
	case RuleExec:
		return append(base, text("execution_id", 32), text("binding_id", 32), text("version_id", 32),
			text("input_mid", 32), text("root_mid", 32), text("causation_mid", 32), text("device_id", 32),
			text("action_id", 32), col("revision", "BIGINT"), col("hop", "INT"), text("state",
				32), text("source_kind", 32),
			col("duration_ms", "BIGINT"), col("action_count", "BIGINT"), col("failed_count", "BIGINT"),
			col("restricted", "BOOL"), text("node_id", 64), text("reason", 64), text("wire_digest", 64))
	case RollupHour, RollupDay:
		return append(base, text("generation_id", 32), text("property_path", 129), col("value_type", "INT"),
			col("sample_count", "BIGINT"), col("value_sum", "DOUBLE"), col("first_ts", "TIMESTAMP"),
			col("last_ts", "TIMESTAMP"), col("min_i", "BIGINT"), col("max_i", "BIGINT"), col("first_i", "BIGINT"),
			col("last_i", "BIGINT"), col("min_f", "DOUBLE"), col("max_f", "DOUBLE"), col("first_f", "DOUBLE"),
			col("last_f", "DOUBLE"))
	case Extension:
		return append(base, text("prop_id", 64), text("value", 16384))
	case Events:
		return append(base, text("event_id", 64), text("event_type", 8),
			text("params", 16000),
			col("receive_time", "TIMESTAMP"), col("backfill", "BOOL"), col("time_corrected", "BOOL"))
	case Status:
		return append(base, col("epoch", "BIGINT"), text("state", 16),
			text("reason", 32),
			text("node", 64), text("remote_addr", 64), text("protocol", 16))
	case DeviceLogs:
		return append(base, text("level", 8), text("module", 64), text("code", 64), text("trace_id", 64),
			text("content", 4096), col("receive_time", "TIMESTAMP"), col("time_corrected", "BOOL"))
	case JobLogs:
		return append(base, text("job_id", 32), text("execution_id", 32), col("attempt", "INT"),
			text("type", 16), text("state", 16), col("progress", "INT"), text("error_reason", 64),
			text("command_mid", 32), col("create_time", "TIMESTAMP"), col("start_time", "TIMESTAMP"))
	case OtaLogs:
		return append(base, col("revision", "BIGINT"), text("kind", 16), text("module", 64),
			text("from_version", 64), text("to_version", 64), text("target_version", 64),
			text("job_id", 32), text("execution_id", 32), col("attempt", "INT"),
			text("state", 16), text("error_reason", 64))
	case Commands:
		return append(base, col("revision", "BIGINT"), text("type", 16), text("mode", 8), text("state", 16),
			text("method", 128), text("topic", 256), col("qos", "INT"), text("device_message_id", 64),
			text("params", 16000),
			text("output", 16000), col("reply_code", "INT"), text("reply_message", 256),
			text("error_reason", 64), text("created_by", 64),
			col("attempts", "INT"), col("sent_time", "TIMESTAMP"), col("delivered_time", "TIMESTAMP"),
			col("finish_time", "TIMESTAMP"),
			col("expire_time", "TIMESTAMP"), col("update_time", "TIMESTAMP"),
			text("command_mid", 32))
	case Messages:
		return append(base, text("topic", 256), text("method", 256), text("device_message_id", 64),
			col("code", "INT"), text("reason", 64), col("payload_size", "INT"),
			Column{Name: "payload", Kind: "VARBINARY", Width: 16384},
			col("event_count", "INT"), col("process_latency_ms", "BIGINT"),
			text("node", 64), text("protocol", 16), col("qos", "INT"),
			col("simulated", "BOOL"), col("duplicate", "BOOL"), text("dropped", 16000), text("gateway_id", 32))
	case Connections:
		return append(base, text("kind", 24), col("epoch", "BIGINT"),
			text("node", 64), text("remote_addr", 64),
			text("protocol", 16), text("mqtt_version", 8), col("reason_code", "INT"),
			text("reason", 32), text("detail", 256),
			col("occur_count", "INT"), text("auth_method", 16), col("keepalive_s", "INT"), text("gateway_id", 32))
	default:
		return nil
	}
}

// ProductColumns 转换 protocol/tsl 已规划的累积列，空结构无须建表。
func ProductColumns(cols []tsl.Column) []Column {
	if len(cols) == 0 {
		return nil
	}
	out := make([]Column, 1, len(cols)+1)
	out[0] = col("ts", "TIMESTAMP")
	for _, c := range cols {
		out = append(out, Column{
			Name: c.Name, Kind: strings.ToUpper(c.Type.String()),
			Width: c.Length, FirstVersion: c.FirstVersion,
		})
	}
	return out
}

// ProductTable 仅按不可变产品 ID 构造超级表名。
func ProductTable(database string, key Key) Target {
	return Target{Database: database, Stable: "prop_" + idgen.Compact(key.ProductID), Product: key}
}

// Validate 在执行 DDL 前把待处理的登记与库清单和固定表名核对。
func (t Target) Validate(devices []string) error {
	if t.Product == (Key{}) && slices.Contains(fixedTargets(), t) {
		return nil
	}
	if !slices.Contains(devices, t.Database) {
		return ErrInvalidSchema
	}
	if t.Product == (Key{}) && slices.Contains(deviceTables(), t.Stable) {
		return nil
	}
	if t.Product.TenantID != uuid.Nil && t.Product.ProductID != uuid.Nil &&
		(t == ProductTable(t.Database, t.Product) || t == MirrorTable(t.Database, t.Product)) {
		return nil
	}
	return ErrInvalidSchema
}

// ParseType 将登记的类型名还原为列定义，只在比较和合并登记时使用。
func ParseType(name, typ string) (Column, error) {
	kind, lenText, ok := strings.Cut(typ, "(")
	if !ok {
		switch kind {
		case "TIMESTAMP", "BOOL", "INT", "BIGINT", "FLOAT", "DOUBLE":
			return col(name, kind), nil
		default:
			return Column{}, ErrInvalidSchema
		}
	}
	if !strings.HasSuffix(lenText, ")") || (kind != "VARCHAR" && kind != "VARBINARY") {
		return Column{}, ErrInvalidSchema
	}
	n, err := strconv.Atoi(strings.TrimSuffix(lenText, ")"))
	if err != nil || n <= 0 {
		return Column{}, ErrInvalidSchema
	}
	return Column{Name: name, Kind: kind, Width: n}, nil
}

// MergeRegistration 将列并入登记，重放旧物模型不会缩小已登记宽度。
func MergeRegistration(known map[string]string, cols []Column) error {
	for _, c := range cols {
		if old, ok := known[c.Name]; ok {
			previous, err := ParseType(c.Name, old)
			if err != nil || previous.Kind != c.Kind {
				return errors.Join(ErrConflict, err)
			}
			if previous.Width >= c.Width {
				continue
			}
		}
		known[c.Name] = c.SQL()
	}
	return nil
}
