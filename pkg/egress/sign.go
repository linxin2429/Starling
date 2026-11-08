package egress

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"
)

// DefaultSignatureTolerance 是验签允许的时间偏差。
const DefaultSignatureTolerance = 5 * time.Minute

// maxSignatureHeaderLen 是签名头长度上限，防止异常输入占用资源。
const maxSignatureHeaderLen = 4096

// 验签错误。
var (
	// ErrInvalidSignature 表示签名头格式错误或签名不匹配。
	ErrInvalidSignature = errors.New("egress: 签名无效")
	// ErrSignatureExpired 表示签名时间戳超出允许的偏差。
	ErrSignatureExpired = errors.New("egress: 签名已过期")
)

// Sign 生成 webhook 签名头 X-Iot-Signature 的值：
//
//	t=<unix 秒>,v1=<hex(HMAC-SHA256(secret, "<t>.<body>"))>
//
// 时间戳参与签名以防重放；接收方用 VerifySignature 校验。
func Sign(secret []byte, ts time.Time, body []byte) string {
	t := strconv.FormatInt(ts.Unix(), 10)
	return "t=" + t + ",v1=" + hex.EncodeToString(mac(secret, t, body))
}

func mac(secret []byte, t string, body []byte) []byte {
	h := hmac.New(sha256.New, secret)
	h.Write([]byte(t))
	h.Write([]byte{'.'})
	h.Write(body)
	return h.Sum(nil)
}

// VerifySignature 校验签名头：时间戳与 now 的偏差不超过 tolerance（≤ 0 时取 DefaultSignatureTolerance），
// 且任一 v1 签名匹配（密钥轮换期间发送方可同时附带新旧两个签名）。签名比较为常量时间。
func VerifySignature(header string, secret, body []byte, now time.Time, tolerance time.Duration) error {
	if len(secret) == 0 || header == "" || len(header) > maxSignatureHeaderLen {
		return ErrInvalidSignature
	}
	if tolerance <= 0 {
		tolerance = DefaultSignatureTolerance
	}
	t, sigs, err := parseSignatureHeader(header)
	if err != nil {
		return err
	}
	sec, err := strconv.ParseInt(t, 10, 64)
	if err != nil {
		return ErrInvalidSignature
	}
	if d := now.Sub(time.Unix(sec, 0)); d > tolerance || d < -tolerance {
		return ErrSignatureExpired
	}
	want := mac(secret, t, body)
	for _, sig := range sigs {
		if hmac.Equal(sig, want) {
			return nil
		}
	}
	return ErrInvalidSignature
}

// parseSignatureHeader 解析 t=…,v1=…[,v1=…]，返回时间戳原文与全部 v1 签名。
func parseSignatureHeader(header string) (t string, sigs [][]byte, err error) {
	for part := range strings.SplitSeq(header, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			return "", nil, ErrInvalidSignature
		}
		switch k {
		case "t":
			t = v
		case "v1":
			sig, err := hex.DecodeString(v)
			if err != nil {
				return "", nil, ErrInvalidSignature
			}
			sigs = append(sigs, sig)
		default: // 忽略未知版本，便于将来升级算法
		}
	}
	if t == "" || len(sigs) == 0 {
		return "", nil, ErrInvalidSignature
	}
	return t, sigs, nil
}
