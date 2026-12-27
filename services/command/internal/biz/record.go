package biz

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
)

const (
	// MaxPayload 是 MQTT 主题与头部预留 1 KiB 后的上限。
	MaxPayload = 255 << 10
	maxJSON    = 16000
)

// RecordJSON 返回可无损存入 text 且能作为 protobuf Value 读取的表示。
// 归档只改变记录，不改实际发送给设备的报文。
func RecordJSON(raw []byte) string {
	if len(raw) <= maxJSON {
		if convertible(raw) {
			return string(raw)
		}
		const prefix = `{"encoding":"base64","data":"`
		const suffix = `"}`
		if len(prefix)+base64.StdEncoding.EncodedLen(len(raw))+len(suffix) <= maxJSON {
			return prefix + base64.StdEncoding.EncodeToString(raw) + suffix
		}
	}
	return fmt.Sprintf(`{"truncated":true,"size":%d,"sha256":"%x"}`, len(raw), sha256.Sum256(raw))
}

// jsontext 默认拒绝重名成员、不合法的 Unicode 和 UTF-8；另防止多值、过深和 double 上溢。
func convertible(raw []byte) bool {
	dec := jsontext.NewDecoder(bytes.NewReader(raw))
	for {
		tok, err := dec.ReadToken()
		if err != nil || dec.StackDepth() > 64 {
			return false
		}
		if tok.Kind() == '0' {
			if _, err := strconv.ParseFloat(tok.String(), 64); err != nil {
				return false
			}
		}
		if dec.StackDepth() == 0 {
			_, err = dec.ReadToken()
			return errors.Is(err, io.EOF)
		}
	}
}

func normalizeReply(code int32, msg string) (int32, string) {
	if code < 0 {
		msg = fmt.Sprintf("code=%d; %s", code, msg)
		code = 400
	}
	msg = strings.ToValidUTF8(strings.ReplaceAll(msg, "\x00", ""), "�")
	if len(msg) > 256 {
		end := 256
		for !utf8.RuneStart(msg[end]) {
			end--
		}
		msg = msg[:end]
	}
	return code, msg
}

// ParseMessageID 接受指令 mid 或十进制设备消息 ID。两种返回值都为零表示无法匹配。
func ParseMessageID(raw string) (uuid.UUID, int64) {
	if len(raw) == 36 || len(raw) == 32 {
		if mid, err := idgen.Parse(raw); err == nil && mid.Version() == 7 && mid.Variant() == uuid.RFC4122 {
			return mid, 0
		}
	}
	n, err := strconv.ParseUint(raw, 10, 32)
	if err != nil {
		return uuid.Nil, 0
	}
	return uuid.Nil, int64(n)
}
