// Package usage 约定 connector 的节点连接数与 processor 的 UTC 日累计在 Valkey 中的格式。
// 每个写者只覆盖自己的绝对值，data-writer 通过 Reader 只读采样（ADR-0066）。
package usage

import (
	"strconv"
	"strings"
	"time"
	"uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// ConnectionKey 返回已校验租户的节点连接 Hash 键，字段为节点名。
func ConnectionKey(tenant uuid.UUID) string {
	return "iot:node:conn:{" + idgen.Compact([16]byte(tenant)) + "}"
}

// DailyKey 返回已校验租户在 at 所属 UTC 日的累计 Hash 键，字段为进程启动时生成的写者 ID。
func DailyKey(tenant uuid.UUID, at time.Time) string {
	return "iot:proc:quota:{" + idgen.Compact([16]byte(tenant)) + "}:" + at.UTC().Format("20060102")
}

// Connection 是节点登记的绝对连接数及按 Valkey 时间计算的到期毫秒时间戳。
type Connection struct {
	Count     int64
	ExpiresMS int64
}

// Encode 编码为「连接数:到期时间」。计数归零时应删除字段。
func (c Connection) Encode() (string, error) {
	if c.Count <= 0 || c.ExpiresMS <= 0 {
		return "", errorx.InvalidField("connection", "连接数和到期时间必须为正")
	}
	return encode(c.Count, c.ExpiresMS), nil
}

// DecodeConnection 读取单个节点的登记。损坏的字段不能视作连接数为零。
func DecodeConnection(raw string) (Connection, error) {
	var c Connection
	if !decode(raw, &c.Count, &c.ExpiresMS) || c.Count == 0 || c.ExpiresMS == 0 {
		return Connection{}, errorx.Internal(errorx.ReasonInternal, "连接数登记损坏")
	}
	return c, nil
}

// Daily 是一个写者或一个租户当天的绝对累计。因日消息配额被拒绝的报文只计入 Rejected。
type Daily struct {
	Messages int64
	Bytes    int64
	Points   int64
	Rejected int64
}

// Encode 编码为「消息:字节:数据点:拒绝」。
func (d Daily) Encode() (string, error) {
	if d.Messages < 0 || d.Bytes < 0 || d.Points < 0 || d.Rejected < 0 {
		return "", errorx.InvalidField("daily", "日累计不能为负")
	}
	return encode(d.Messages, d.Bytes, d.Points, d.Rejected), nil
}

// DecodeDaily 读取单个写者的日累计。缺列、多列或非法数值均使整条无效。
func DecodeDaily(raw string) (Daily, error) {
	var d Daily
	if !decode(raw, &d.Messages, &d.Bytes, &d.Points, &d.Rejected) {
		return Daily{}, errorx.Internal(errorx.ReasonInternal, "日累计登记损坏")
	}
	return d, nil
}

func encode(fields ...int64) string {
	buf := make([]byte, 0, 20*len(fields))
	for i, v := range fields {
		if i != 0 {
			buf = append(buf, ':')
		}
		buf = strconv.AppendInt(buf, v, 10)
	}
	return string(buf)
}

// 只接受规范的非负十进制 BIGINT，先限制长度，避免解析损坏的大值。
func decode(raw string, fields ...*int64) bool {
	if len(raw) >= 20*len(fields) {
		return false
	}
	for i, dst := range fields {
		token, rest, more := strings.Cut(raw, ":")
		if more != (i+1 < len(fields)) || token == "" || token[0] < '0' || (len(token) > 1 && token[0] == '0') {
			return false
		}
		n, err := strconv.ParseInt(token, 10, 64)
		if err != nil {
			return false
		}
		*dst = n
		raw = rest
	}
	return true
}
