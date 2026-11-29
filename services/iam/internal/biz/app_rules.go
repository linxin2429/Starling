package biz

import (
	"encoding/base32"
	"encoding/hex"
	"fmt"
	"net/netip"
	"slices"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/authz"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
)

// 本文件是应用字段与访问密钥格式的纯函数规则（设计文档第 7.4、8.2 节，ADR-0025）。

// AK 格式：ak1-{租户 ID 的 32 位紧凑小写十六进制}-{16 字节随机数的小写 base32，无填充}，总长 63。
const (
	accessKeyPrefix    = "ak1-"
	accessKeyTenantLen = 32
	accessKeyRandomLen = 26
	accessKeyLen       = len(accessKeyPrefix) + accessKeyTenantLen + 1 + accessKeyRandomLen
)

// 应用限流参数的取值范围（与 proto 一致）。
const (
	maxAppRateLimitRPS   = 10000
	maxAppRateLimitBurst = 20000
)

// accessKeyEncoding 是 AK 随机段的编码：小写 base32（RFC 4648 字母表的小写形式），无填充。
var accessKeyEncoding = base32.NewEncoding("abcdefghijklmnopqrstuvwxyz234567").WithPadding(base32.NoPadding)

// FormatAccessKeyID 返回 AK 字符串（ADR-0025）：ak1-{租户 ID 的 32 位紧凑十六进制}-{16 字节随机数的小写 base32}。
func FormatAccessKeyID(tenantID uuid.UUID, random [16]byte) string {
	return accessKeyPrefix + idgen.Compact(tenantID) + "-" + accessKeyEncoding.EncodeToString(random[:])
}

// ParseAccessKeyID 解析 AK 中的租户；格式不符（前缀、长度、字母表、租户段不是规范的小写紧凑形式）返回 false。
func ParseAccessKeyID(s string) (uuid.UUID, bool) {
	if len(s) != accessKeyLen || !strings.HasPrefix(s, accessKeyPrefix) {
		return uuid.Nil, false
	}
	tenant := s[len(accessKeyPrefix) : len(accessKeyPrefix)+accessKeyTenantLen]
	rest := s[len(accessKeyPrefix)+accessKeyTenantLen:]
	if rest[0] != '-' || tenant != strings.ToLower(tenant) || !isAccessKeyBase32(rest[1:]) {
		return uuid.Nil, false
	}
	var id uuid.UUID
	if _, err := hex.Decode(id[:], []byte(tenant)); err != nil {
		return uuid.Nil, false
	}
	return id, true
}

// isAccessKeyBase32 判断 s 只含小写 base32 字母表（a-z、2-7）的字符。
func isAccessKeyBase32(s string) bool {
	for i := range len(s) {
		if c := s[i]; (c < 'a' || c > 'z') && (c < '2' || c > '7') {
			return false
		}
	}
	return true
}

// ParseAppAllowlist 解析应用 IP 白名单（CIDR 或单个 IP）：逐项解析同 ParseAllowlist（单个 IP 取 /32 或 /128，IPv4 映射
// 地址先 Unmap，一律清零主机位），只是字段路径为 app.ip_allowlist[i]；再经 normalizeAllowlist 去重排序。
func ParseAppAllowlist(items []string) ([]netip.Prefix, error) {
	out := make([]netip.Prefix, 0, len(items))
	for i, s := range items {
		pfx, err := netip.ParsePrefix(s)
		if err != nil {
			addr, aerr := netip.ParseAddr(s)
			if aerr != nil {
				return nil, InvalidField(fmt.Sprintf("app.ip_allowlist[%d]", i), "须为 CIDR 或 IP 地址")
			}
			pfx = netip.PrefixFrom(addr.Unmap(), addr.Unmap().BitLen())
		}
		out = append(out, pfx.Masked())
	}
	return normalizeAllowlist(out), nil
}

// normalizeAppScopes 校验并规范化 scopes：每个模式须合法（否则 ErrPermissionInvalid，metadata permission），
// 规范化为 Pattern.String() 后升序去重；空输入返回空切片（不收窄）。
func normalizeAppScopes(scopes []string) ([]string, error) {
	out := make([]string, 0, len(scopes))
	for _, s := range scopes {
		p, err := authz.ParsePattern(s)
		if err != nil {
			return nil, ErrPermissionInvalid.WithMetadata("permission", s)
		}
		out = append(out, p.String())
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

// validateAppRateLimit 校验限流参数（nil 合法，表示使用 apigw 默认值）：requests_per_second 为 1～10000，
// burst 为 0～20000（0 表示与 requests_per_second 相同）。
func validateAppRateLimit(r *AppRateLimit) error {
	switch {
	case r == nil:
		return nil
	case r.RPS == 0:
		return InvalidField("app.rate_limit.requests_per_second", "必填")
	case r.RPS < 0 || r.RPS > maxAppRateLimitRPS:
		return InvalidField("app.rate_limit.requests_per_second", "须为 1～"+strconv.Itoa(maxAppRateLimitRPS))
	case r.Burst < 0 || r.Burst > maxAppRateLimitBurst:
		return InvalidField("app.rate_limit.burst", "须为 0～"+strconv.Itoa(maxAppRateLimitBurst))
	default:
		return nil
	}
}

// validateAppDisplayName 校验显示名非空白（原样存储，长度由 proto 保证）。
func validateAppDisplayName(name string) error {
	if strings.TrimSpace(name) == "" {
		return InvalidField("app.display_name", "不能为空")
	}
	return nil
}
