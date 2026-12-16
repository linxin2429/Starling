// Package pgconn 校验 iotctl 运维命令的 PostgreSQL 地址，避免查询参数覆盖目标或注入口令。
package pgconn

import (
	"errors"
	"fmt"
	"net/url"
)

// ParseURL 限定账号、主机和目标数据库，预发布与生产仅允许校验服务身份的 TLS 连接。
func ParseURL(dsn, database string, strict bool) (*url.URL, error) {
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Hostname() == "" ||
		u.User.Username() == "" || u.Path != "/"+database || u.RawPath != "" || u.Fragment != "" {
		return nil, fmt.Errorf("pg: dsn 应为 postgres://账号@主机:端口/%s 并显式指定 sslmode", database)
	}
	params, err := url.ParseQuery(u.RawQuery)
	if _, ok := u.User.Password(); ok || err != nil {
		return nil, errors.New("pg: dsn 禁止内嵌口令或使用非法查询参数")
	}
	if err := validateTLS(params, strict); err != nil {
		return nil, err
	}
	return u, nil
}

func validateTLS(params url.Values, strict bool) error {
	for k, v := range params {
		switch k {
		case "sslmode", "sslrootcert", "sslkey", "sslcert":
			if len(v) != 1 {
				return errors.New("pg: dsn 禁止重复的 TLS 参数")
			}
		default:
			return errors.New("pg: dsn 只允许 TLS 参数")
		}
	}
	if params.Get("sslmode") == "" || strict && params.Get("sslmode") != "verify-full" {
		return errors.New("pg: dsn 必须指定 sslmode，预发布与生产要求 verify-full")
	}
	return nil
}
