package service

import (
	"net/netip"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// 本文件解析 AuditService 两个 List 方法的过滤（AIP-160 子集，复用 listing.ParseFilter）：occur_time 只允许 >= 与 < 各一次，
// 其余字段只允许 = 且各至多一次、值不能为空；枚举字段同时接受完整枚举名与短名。解析结果同时给出规范化的条件列表，
// 作为 page_token 的条件摘要（两种写法得到相同的令牌）。

// logTimeField 是两类日志共有的时间过滤字段。
const logTimeField = "occur_time"

// logResults 是 result 过滤值（完整枚举名与短名）到落库取值的映射（两类日志的 Result 枚举取值相同）。
var logResults = map[string]biz.LogResult{
	"RESULT_SUCCEEDED": biz.LogResultSucceeded, "SUCCEEDED": biz.LogResultSucceeded,
	"RESULT_FAILED": biz.LogResultFailed, "FAILED": biz.LogResultFailed,
}

// loginLogEvents 是 event 过滤值（完整枚举名与短名）到落库取值的映射。
var loginLogEvents = map[string]biz.LoginEvent{
	"EVENT_LOGIN": biz.LoginEventLogin, "LOGIN": biz.LoginEventLogin,
	"EVENT_LOGOUT": biz.LoginEventLogout, "LOGOUT": biz.LoginEventLogout,
	"EVENT_CHANGE_EXPIRED_PASSWORD": biz.LoginEventChangeExpiredPassword,
	"CHANGE_EXPIRED_PASSWORD":       biz.LoginEventChangeExpiredPassword,
	"EVENT_REFRESH_TOKEN_REUSED":    biz.LoginEventRefreshTokenReused,
	"REFRESH_TOKEN_REUSED":          biz.LoginEventRefreshTokenReused,
}

// logFilter 是一次日志过滤的解析结果。
type logFilter[F any] struct {
	// Range 为 occur_time 给出的边界。
	Range biz.LogTimeRange
	// Filter 为其余字段的过滤。
	Filter F
	// Canonical 为规范化的条件（固定顺序、未给出的字段为空串），用于 page_token 的条件摘要。
	Canonical []string
}

// parseLogFilter 解析过滤表达式：occur_time 由本函数处理，fields 中的其余字段（只允许 =、各至多一次、值非空）交给 apply。
func parseLogFilter(s string, fields []string, apply func(field, value string) error) (biz.LogTimeRange, error) {
	spec := map[string]listing.FilterField{logTimeField: {Ordered: true}}
	for _, f := range fields {
		spec[f] = listing.FilterField{}
	}
	conds, err := listing.ParseFilter(s, spec)
	if err != nil {
		return biz.LogTimeRange{}, err
	}
	var r biz.LogTimeRange
	seen := map[string]bool{}
	for _, c := range conds {
		if c.Field == logTimeField {
			if err := setLogTime(&r, c, seen); err != nil {
				return biz.LogTimeRange{}, err
			}
			continue
		}
		if c.Op != listing.OpEq {
			return biz.LogTimeRange{}, listing.InvalidFilter("字段 " + c.Field + " 只支持 =")
		}
		if seen[c.Field] {
			return biz.LogTimeRange{}, listing.InvalidFilter("字段 " + c.Field + " 只能出现一次")
		}
		seen[c.Field] = true
		if c.Value == "" {
			return biz.LogTimeRange{}, listing.InvalidFilter("字段 " + c.Field + " 的值不能为空")
		}
		if err := apply(c.Field, c.Value); err != nil {
			return biz.LogTimeRange{}, err
		}
	}
	return r, nil
}

// logTimeMin 是 occur_time 过滤值的下限（更早的时间没有意义，也避免与「未给出」的零值混淆）。
var logTimeMin = time.Unix(0, 0).UTC()

// setLogTime 处理 occur_time 条件：只允许 >= 与 < 各一次（seen 记录已出现的运算符），值为 RFC 3339 时间。
func setLogTime(r *biz.LogTimeRange, c listing.FilterCondition, seen map[string]bool) error {
	var key string
	switch c.Op {
	case listing.OpGe:
		key = logTimeField + " >="
	case listing.OpLt:
		key = logTimeField + " <"
	default:
		return listing.InvalidFilter("occur_time 只支持 >= 与 <")
	}
	if seen[key] {
		return listing.InvalidFilter("条件 " + key + " 只能出现一次")
	}
	seen[key] = true
	t, err := time.Parse(time.RFC3339Nano, c.Value)
	if err != nil {
		return listing.InvalidFilter("occur_time 须为 RFC 3339 时间，如 2026-11-01T00:00:00Z")
	}
	if t.Before(logTimeMin) {
		return listing.InvalidFilter("occur_time 不能早于 1970-01-01T00:00:00Z")
	}
	if c.Op == listing.OpGe {
		r.From = t.UTC()
	} else {
		r.To = t.UTC()
	}
	return nil
}

// logTimeText 返回时间的规范文本（RFC 3339 纳秒、UTC）；零值为空串。
func logTimeText(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

// uuidText 返回 UUID 的文本；uuid.Nil 为空串。
func uuidText(id uuid.UUID) string {
	if id == uuid.Nil {
		return ""
	}
	return id.String()
}

// parseFilterName 解析过滤值中的资源名 prefix{uuid}（不接受 uuid.Nil），非法时返回 INVALID_ARGUMENT（field.filter）。
func parseFilterName(field, value, prefix string) (uuid.UUID, error) {
	s, ok := strings.CutPrefix(value, prefix)
	id, err := uuid.Parse(s)
	if !ok || err != nil || id == uuid.Nil || len(s) != len(uuid.Nil.String()) {
		return uuid.Nil, listing.InvalidFilter("字段 " + field + " 须为 " + prefix + "{id}")
	}
	return id, nil
}

// parseLogResult 解析 result 过滤值。
func parseLogResult(value string) (biz.LogResult, error) {
	r, ok := logResults[value]
	if !ok {
		return "", listing.InvalidFilter("result 只支持 RESULT_SUCCEEDED / RESULT_FAILED（或 SUCCEEDED / FAILED）")
	}
	return r, nil
}

// auditLogFilterFields 是 ListAuditLogs 除 occur_time 外的过滤字段。
var auditLogFilterFields = []string{
	"source", "actor_id", "resource_type", "resource_name", "action", "result", "tenant",
}

// parseAuditLogFilter 解析 ListAuditLogs 的过滤；tenant 取值为 tenants/{tenant}。
func parseAuditLogFilter(s string) (*logFilter[biz.AuditLogFilter], error) {
	var f biz.AuditLogFilter
	rng, err := parseLogFilter(s, auditLogFilterFields, func(field, value string) error {
		var err error
		switch field {
		case "source":
			f.Source = value
		case "actor_id":
			f.ActorID = value
		case "resource_type":
			f.ResourceType = value
		case "resource_name":
			f.ResourceName = value
		case "action":
			f.Action = value
		case "result":
			f.Result, err = parseLogResult(value)
		case "tenant":
			f.Tenant, err = parseFilterName(field, value, tenantNamePrefix)
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return &logFilter[biz.AuditLogFilter]{
		Range: rng, Filter: f,
		Canonical: []string{
			logTimeText(rng.From), logTimeText(rng.To), f.Source, f.ActorID, f.ResourceType, f.ResourceName, f.Action,
			string(f.Result), uuidText(f.Tenant),
		},
	}, nil
}

// loginLogFilterFields 是 ListLoginLogs 除 occur_time 外的过滤字段。
var loginLogFilterFields = []string{"user", "username", "event", "result", "client_ip"}

// parseLoginLogFilter 解析 ListLoginLogs 的过滤：user 取值为 users/{user}；username 按登录时的规则规范化（去空白、
// 转小写）；client_ip 为不带 zone 的 IP 地址。
func parseLoginLogFilter(s string) (*logFilter[biz.LoginLogFilter], error) {
	var f biz.LoginLogFilter
	rng, err := parseLogFilter(s, loginLogFilterFields, func(field, value string) error {
		var err error
		switch field {
		case "user":
			f.UserID, err = parseFilterName(field, value, userNamePrefix)
		case "username":
			if f.Username = strings.ToLower(strings.TrimSpace(value)); f.Username == "" {
				err = listing.InvalidFilter("字段 username 的值不能为空")
			}
		case "event":
			var ok bool
			if f.Event, ok = loginLogEvents[value]; !ok {
				err = listing.InvalidFilter("event 只支持 EVENT_LOGIN / EVENT_LOGOUT / EVENT_CHANGE_EXPIRED_PASSWORD / " +
					"EVENT_REFRESH_TOKEN_REUSED（或去掉 EVENT_ 前缀的短名）")
			}
		case "result":
			f.Result, err = parseLogResult(value)
		case "client_ip":
			if f.ClientIP, err = netip.ParseAddr(value); err != nil || f.ClientIP.Zone() != "" {
				err = listing.InvalidFilter("client_ip 须为 IP 地址")
			}
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	ip := ""
	if f.ClientIP.IsValid() {
		ip = f.ClientIP.String()
	}
	return &logFilter[biz.LoginLogFilter]{
		Range: rng, Filter: f,
		Canonical: []string{
			logTimeText(rng.From), logTimeText(rng.To), uuidText(f.UserID), f.Username, string(f.Event),
			string(f.Result), ip,
		},
	}, nil
}
