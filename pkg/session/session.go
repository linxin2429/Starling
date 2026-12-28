// Package session 提供 Valkey 会话注册表的键、字段编解码与只读访问。
// 只有 connector 可以写入，其他服务读取后必须核对租户和设备 ID（SEC-55）。
// 登记的会话可能已被接管，投递结果以接入节点的回执为准。
package session

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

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
	// pkg 不依赖 protocol。这里的格式与设备协议 §2.1、NodeControl.client_id 一致。
	clientIDPattern = regexp.MustCompile(`^[A-Za-z0-9]{8,32}\.[A-Za-z0-9_@:-]{4,64}$`)
)

// Decode 解码独立的会话哈希，忽略后续版本新增的字段。缺失或损坏的字段只报告字段名。
// 从注册表读取时须用 DeviceKey.Decode，同时校验连接 ID 是否与键中的设备身份一致。
func Decode(fields map[string]string) (Session, error) {
	return decode(fields, nil)
}

// Decode 解码指定设备键下的会话。直连使用自身的 ClientId 与 epoch，
// 子设备使用网关的 ClientId 与网关的连接代次，后者独立于子设备 epoch。
func (k DeviceKey) Decode(fields map[string]string) (Session, error) {
	return decode(fields, &k)
}

func decode(fields map[string]string, key *DeviceKey) (Session, error) {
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
	case s.GatewayID == s.DeviceID:
		return Session{}, invalid("gw")
	case !s.validConnection(key):
		return Session{}, invalid("conn")
	case s.MQTTVersion != "3.1.1" && s.MQTTVersion != "5":
		return Session{}, invalid("mv")
	}
	return s, nil
}

func (s Session) validConnection(key *DeviceKey) bool {
	if len(s.ConnectionID) > 128 {
		return false
	}
	clientID, epoch, ok := strings.Cut(s.ConnectionID, "#")
	if !ok || epoch == "" || len(epoch) > 19 || epoch[0] < '1' || epoch[0] > '9' ||
		!clientIDPattern.MatchString(clientID) {
		return false
	}
	n, err := strconv.ParseInt(epoch, 10, 64)
	direct := s.GatewayID == uuid.Nil
	if err != nil || direct && n != s.Epoch {
		return false
	}
	if key == nil {
		return true
	}
	own := clientID == key.ProductKey+"."+key.DeviceName
	return direct == own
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
