// Package session 提供 Valkey 会话注册表的键、字段编解码与只读访问。
// 只有 connector 可以写入，其他服务读取后必须核对租户和设备 ID（SEC-55）。
// 登记的会话可能已被接管，投递结果以接入节点的回执为准。
package session

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
)

// Key 返回设备会话键。产品 Key 全局唯一，产品与设备名均不允许出现点和花括号。
func Key(productKey, deviceName string) string {
	return "iot:sess:{" + productKey + "." + deviceName + "}"
}

// EpochKey 返回与会话同槽的 epoch 计数器键。
func EpochKey(productKey, deviceName string) string {
	return Key(productKey, deviceName) + ":epoch"
}

// NodeIndexKey 返回以租约到期毫秒为分数的节点索引键。
func NodeIndexKey() string { return "iot:node:index" }

// NodeSessionsKey 返回节点上的会话集合键，成员为 productKey.deviceName。
func NodeSessionsKey(node string) string { return "iot:node:{" + node + "}:sess" }

// Session 是最近一次登记的会话，供下行寻址、状态复核与宕机回收使用。
// 直连设备的 GatewayID 为零值。Revision 为建立连接时的设备认证版本。
type Session struct {
	TenantID, ProductID, DeviceID, GatewayID uuid.UUID
	Epoch                                    int64
	Node, ConnectionID                       string
	Revision                                 int64
	ConnectTime                              time.Time
	MQTTVersion                              string
}

// Matches 核对归属，防止设备删除后同名重建导致错投。
func (s Session) Matches(tenantID, deviceID uuid.UUID) bool {
	return tenantID != uuid.Nil && deviceID != uuid.Nil && s.TenantID == tenantID && s.DeviceID == deviceID
}

// Encode 返回供 connector 写入的十个哈希字段。ID 使用 32 位紧凑形式，连接时间精确到毫秒。
func Encode(s Session) map[string]string {
	var gateway string
	if s.GatewayID != uuid.Nil {
		gateway = idgen.Compact(s.GatewayID)
	}
	return map[string]string{
		"tid":   idgen.Compact(s.TenantID),
		"pid":   idgen.Compact(s.ProductID),
		"did":   idgen.Compact(s.DeviceID),
		"gw":    gateway,
		"epoch": strconv.FormatInt(s.Epoch, 10),
		"node":  s.Node,
		"conn":  s.ConnectionID,
		"rev":   strconv.FormatInt(s.Revision, 10),
		"ts":    strconv.FormatInt(s.ConnectTime.UnixMilli(), 10),
		"mv":    s.MQTTVersion,
	}
}

var (
	// ErrInvalidSession 表示会话数据残缺或非法，不能作为离线的依据。
	ErrInvalidSession = errors.New("session: 会话字段无效")

	nodePattern = regexp.MustCompile(`^[a-z0-9_-]{1,64}$`)
)

// Decode 解码会话哈希，忽略后续版本新增的字段。缺失或损坏的字段只报告字段名。
func Decode(fields map[string]string) (Session, error) {
	var s Session
	if err := decodeIDs(fields, &s); err != nil {
		return Session{}, err
	}
	var ts int64
	for _, field := range []struct {
		key string
		dst *int64
	}{
		{"epoch", &s.Epoch}, {"rev", &s.Revision}, {"ts", &ts},
	} {
		v, err := strconv.ParseInt(fields[field.key], 10, 64)
		if err != nil || v <= 0 {
			return Session{}, invalid(field.key)
		}
		*field.dst = v
	}
	s.ConnectTime = time.UnixMilli(ts).UTC()
	s.Node, s.ConnectionID, s.MQTTVersion = fields["node"], fields["conn"], fields["mv"]
	switch {
	case s.ConnectTime.Year() > 9999: // 超过 protobuf Timestamp 上限
		return Session{}, invalid("ts")
	case !nodePattern.MatchString(s.Node):
		return Session{}, invalid("node")
	case s.ConnectionID == "" || len(s.ConnectionID) > 128 || !utf8.ValidString(s.ConnectionID):
		return Session{}, invalid("conn")
	case s.MQTTVersion != "3.1.1" && s.MQTTVersion != "5":
		return Session{}, invalid("mv")
	}
	return s, nil
}

func decodeIDs(fields map[string]string, s *Session) error {
	for _, field := range []struct {
		key string
		dst *uuid.UUID
	}{
		{"tid", &s.TenantID}, {"pid", &s.ProductID}, {"did", &s.DeviceID}, {"gw", &s.GatewayID},
	} {
		value, exists := fields[field.key]
		if field.key == "gw" && exists && value == "" {
			continue
		}
		id, err := idgen.FromCompact(value)
		if err != nil || id == uuid.Nil {
			return invalid(field.key)
		}
		*field.dst = id
	}
	return nil
}

func invalid(field string) error { return fmt.Errorf("%w: %s", ErrInvalidSession, field) }
