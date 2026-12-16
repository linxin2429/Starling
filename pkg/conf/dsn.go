package conf

import (
	"errors"
	"net/url"
	"strings"
)

// errDSNMalformed 是连接串无法解析时的问题描述；不包含连接串本身，避免口令进入日志（CFG-51）。
var errDSNMalformed = errors.New("连接串格式非法，无法检查内嵌口令")

// dsnPassword 提取连接串中内嵌的口令；不含口令时返回空字符串。支持两种格式：
//
//   - URL：scheme://user:pass@host[,host2]/path?password=…（PostgreSQL、Valkey、NATS、代理等），
//     userinfo 中的口令与查询参数 password 都会被检查，拒绝重复指定，避免与驱动的优先级不一致；
//   - libpq 键值对：host=… user=… password='…'（值可用单引号包裹，反斜杠转义）。
//
// 既不含 "://" 也不含 "=" 的值（如 host:port）视为不含口令。
func dsnPassword(dsn string) (string, error) {
	if dsn == "" {
		return "", nil
	}
	if scheme, rest, ok := strings.Cut(dsn, "://"); ok && !strings.Contains(scheme, "=") {
		return urlPassword(scheme, rest)
	}
	if !strings.Contains(dsn, "=") {
		return "", nil
	}
	return keyValuePassword(dsn)
}

// urlPassword 从 URL 去掉 scheme 后的部分提取口令。不使用 url.Parse：PostgreSQL 的多主机写法
// （host1:5432,host2:5432）与部分驱动特有的写法不被它接受，这里只需要 userinfo 与查询参数。
func urlPassword(scheme, rest string) (string, error) {
	authority, tail := rest, ""
	var password string
	if i := strings.IndexAny(rest, "/?#"); i >= 0 {
		authority, tail = rest[:i], rest[i:]
	}
	if userinfo, _, ok := strings.CutLast(authority, "@"); ok {
		user, pass, hasPassword := strings.Cut(userinfo, ":")
		// NATS 同时支持 nats://token@host 与 nats://user:pass@host。
		if !hasPassword && strings.EqualFold(scheme, "nats") {
			pass = user
		}
		if pass != "" {
			p, err := url.PathUnescape(pass)
			if err != nil {
				return "", errDSNMalformed
			}
			password = p
		}
	}
	query, _, _ := strings.Cut(tail, "#")
	_, query, ok := strings.Cut(query, "?")
	if !ok {
		return password, nil
	}
	values, err := url.ParseQuery(query)
	if err != nil {
		return "", errDSNMalformed
	}
	if len(values["password"]) > 1 || password != "" && values.Has("password") {
		return "", errDSNMalformed
	}
	if password != "" {
		return password, nil
	}
	return values.Get("password"), nil
}

// keyValuePassword 按 libpq 键值对语法提取 password 的值。
func keyValuePassword(dsn string) (string, error) {
	s := dsn
	var password string
	var found bool
	for {
		s = strings.TrimLeft(s, " \t\n\r")
		if s == "" {
			return password, nil
		}
		eq := strings.IndexByte(s, '=')
		if eq <= 0 {
			return "", errDSNMalformed
		}
		key := strings.TrimRight(s[:eq], " \t\n\r")
		if key == "" || strings.ContainsAny(key, " \t\n\r") {
			return "", errDSNMalformed
		}
		value, remain, err := kvValue(strings.TrimLeft(s[eq+1:], " \t\n\r"))
		if err != nil {
			return "", err
		}
		if key == "password" {
			if found {
				return "", errDSNMalformed
			}
			password, found = value, true
		}
		s = remain
	}
}

// kvValue 读取一个键值对的值：单引号包裹时读到未转义的结束引号，否则读到空白；反斜杠转义下一个字符。
func kvValue(s string) (value, remain string, err error) {
	var b strings.Builder
	quoted := strings.HasPrefix(s, "'")
	if quoted {
		s = s[1:]
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '\\':
			if i+1 >= len(s) {
				return "", "", errDSNMalformed
			}
			i++
			b.WriteByte(s[i])
		case quoted && c == '\'':
			return b.String(), s[i+1:], nil
		case !quoted && strings.IndexByte(" \t\n\r", c) >= 0:
			return b.String(), s[i:], nil
		default:
			b.WriteByte(c)
		}
	}
	if quoted {
		return "", "", errDSNMalformed
	}
	return b.String(), "", nil
}
