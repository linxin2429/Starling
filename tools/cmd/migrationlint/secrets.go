package main

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

type column struct {
	path, dataType string
}

// schema 依次应用一个服务的前滚迁移，记录各表现有的列。不解析 DO 块和函数体中的语句。
type schema map[string]map[string]column

var (
	anyTable = regexp.MustCompile(`(?is)^\s*CREATE\s+(?:(?:GLOBAL|LOCAL)\s+)?` +
		`(?:(?:UNLOGGED|TEMP|TEMPORARY|FOREIGN)\s+)?TABLE\s+` +
		`(?:IF\s+NOT\s+EXISTS\s+)?([\w."]+)\s*(.*)$`)
	partitionOf = regexp.MustCompile(`(?is)^PARTITION\s+OF\b`)
	alterTable  = regexp.MustCompile(`(?is)^\s*ALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?(?:ONLY\s+)?([\w."]+)\s+(.*)$`)
	dropTable   = regexp.MustCompile(`(?is)^\s*DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?` +
		`([\w.",\s]+?)(?:\s+(?:CASCADE|RESTRICT))?\s*$`)
	addColumn  = regexp.MustCompile(`(?is)^\s*ADD\s+(?:COLUMN\s+)?(?:IF\s+NOT\s+EXISTS\s+)?(.*)$`)
	alterType  = regexp.MustCompile(`(?is)^\s*ALTER\s+(?:COLUMN\s+)?([\w"]+)\s+(?:SET\s+DATA\s+)?TYPE\s+(.*)$`)
	dropColumn = regexp.MustCompile(`(?is)^\s*DROP\s+(?:COLUMN\s+)?(?:IF\s+EXISTS\s+)?([\w"]+)`)
	rename     = regexp.MustCompile(`(?is)^\s*RENAME\s+(?:COLUMN\s+)?([\w"]+)\s+TO\s+([\w"]+)\s*$`)
	renameTo   = regexp.MustCompile(`(?is)^\s*RENAME\s+TO\s+([\w"]+)\s*$`)
	columnDef  = regexp.MustCompile(`(?is)^\s*([\w"]+)\s+([\w".]+)`)
	constraint = regexp.MustCompile(`(?i)^\s*(?:CONSTRAINT|PRIMARY|UNIQUE|CHECK|FOREIGN|EXCLUDE)\b`)
	likeTable  = regexp.MustCompile(`(?i)^\s*LIKE\b`)

	secretName = regexp.MustCompile(`(?:^|_)(?:secret|password|passwd|passphrase|credential|token|psk|apikey|key_pem|` +
		`(?:access|api|auth|ca|client|encryption|master|private|session|shared|signing)_key)s?(?:_|$)`)
	oneWay = regexp.MustCompile(`_(?:hash|hmac|digest)$`)
	// 数值、时间和标识类型放不下凭据。其余类型一律按可能存放凭据处理。
	metadata = regexp.MustCompile(`^(?:bigint|integer|smallint|int[248]?|bool(?:ean)?|uuid|date|time(?:tz)?|` +
		`timestamp(?:tz)?|interval|numeric|real|double)$`)

	// 名称命中凭据、内容不是凭据的列，键为「服务.表.列」。新增时写明内容，并经评审确认。
	notSecret = map[string]string{ //nolint:gosec // 只有列名和说明，没有凭据
		"alarm.alarm_policy_revision.page_token":   "交接清单的分页位置",
		"alarm.alarm_schedule.page_token":          "交接清单的分页位置",
		"alarm.alarm_template_revision.page_token": "交接清单的分页位置",
		"data.rollup_policy.count_token":           "设备分页位置",
		"data.rollup_window.page_token":            "设备分页位置",
		"iam.app_access_key.access_key_id":         "随请求公开传输的密钥编号",
		"iam.iam_user.password_history":            "历史口令的 argon2id 哈希（PG-64）",
	}
)

// apply 遇到无法确定列的写法时返回错误，不能当作没有敏感字段。
func (s schema) apply(path, up string) error {
	stmts, err := statements(up)
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	for _, stmt := range stmts {
		if m := anyTable.FindStringSubmatch(stmt); m != nil {
			err = s.create(path, identifier(m[1]), m[2])
		} else if m := alterTable.FindStringSubmatch(stmt); m != nil {
			err = s.alter(path, identifier(m[1]), m[2])
		} else if m := dropTable.FindStringSubmatch(stmt); m != nil {
			for name := range strings.SplitSeq(m[1], ",") {
				delete(s, identifier(name))
			}
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (s schema) create(path, name, body string) error {
	if partitionOf.MatchString(body) {
		return nil // 列与父表相同
	}
	list, ok := strings.CutPrefix(body, "(")
	if !ok {
		return fmt.Errorf("%s: 无法核对 %s 的列，须在 CREATE TABLE 中逐列写明（SEC-04）", path, name)
	}
	s[name] = map[string]column{}
	for _, def := range split(list) {
		if err := s.add(path, name, def); err != nil {
			return err
		}
	}
	return nil
}

func (s schema) add(path, table, def string) error {
	if constraint.MatchString(def) {
		return nil
	}
	m := columnDef.FindStringSubmatch(def)
	if m == nil || likeTable.MatchString(def) {
		return fmt.Errorf("%s: 无法核对 %s 的列定义 %q，须写明列名和类型（SEC-04）", path, table, strings.TrimSpace(def))
	}
	s[table][identifier(m[1])] = column{path, identifier(m[2])}
	return nil
}

func (s schema) alter(path, name, actions string) error {
	if s[name] == nil {
		s[name] = map[string]column{}
	}
	table := s[name]
	for _, action := range split(actions) {
		if m := renameTo.FindStringSubmatch(action); m != nil {
			delete(s, name)
			s[identifier(m[1])] = table
		} else if m := rename.FindStringSubmatch(action); m != nil {
			from, to := identifier(m[1]), identifier(m[2])
			table[to] = column{path, table[from].dataType}
			delete(table, from)
		} else if m := alterType.FindStringSubmatch(action); m != nil {
			if err := s.add(path, name, m[1]+" "+m[2]); err != nil {
				return err
			}
		} else if m := addColumn.FindStringSubmatch(action); m != nil {
			if err := s.add(path, name, m[1]); err != nil {
				return err
			}
		} else if m := dropColumn.FindStringSubmatch(action); m != nil {
			delete(table, identifier(m[1]))
		}
	}
	return nil
}

// check 核对敏感字段的命名与类型。列名只能说明设计意图，写入的内容是否已加密仍由评审和测试确认。
func (s schema) check(service string) []error {
	var failures []error
	for table, columns := range s {
		versioned := false
		for name := range columns {
			versioned = versioned || strings.HasSuffix(name, "key_version")
		}
		for name, c := range columns {
			key := service + "." + table + "." + name
			if msg := c.violation(name, versioned, notSecret[key] != ""); msg != "" {
				failures = append(failures, fmt.Errorf("%s: %s %s", c.path, key, msg))
			}
		}
	}
	slices.SortFunc(failures, func(a, b error) int { return strings.Compare(a.Error(), b.Error()) })
	return failures
}

func (c column) violation(name string, versioned, registered bool) string {
	switch {
	case strings.HasSuffix(name, "_cipher"):
		if c.dataType != "bytea" {
			return fmt.Sprintf("是密文列，类型须为 bytea，实际为 %s（SEC-04、PG-63）", c.dataType)
		}
		if !versioned {
			return "所在的表没有 key_version，无法确定解密所用的密钥（SEC-04、PG-63）"
		}
	case registered, oneWay.MatchString(name), metadata.MatchString(c.dataType):
	case secretName.MatchString(name):
		return fmt.Sprintf("像是凭据。加密后存入 %s_cipher，只需比对时存哈希。"+
			"确非凭据时在 notSecret 登记（SEC-04、PG-63、PG-64）", name)
	}
	return ""
}

func identifier(name string) string {
	name = strings.ToLower(strings.ReplaceAll(strings.TrimSpace(name), `"`, ""))
	return name[strings.LastIndexByte(name, '.')+1:]
}

var (
	// opaque 匹配注释、字符串和美元引用，其中的分号、括号和逗号不参与切分。
	opaque = regexp.MustCompile(`(?s)--[^\n]*|/\*.*?\*/|\b[eE]'(?:[^'\\]|\\.|'')*'|'(?:[^']|'')*'|\$\$.*?\$\$`)
	quote  = regexp.MustCompile(`'|\$\w*\$`)
)

func statements(sql string) ([]string, error) {
	sql = opaque.ReplaceAllString(sql, " ")
	if quote.MatchString(sql) {
		return nil, errors.New("有不成对的引号或带标签的美元引用，无法核对敏感字段。美元引用统一写 $$（SEC-04）")
	}
	return strings.Split(sql, ";"), nil
}

// split 按顶层逗号切分，遇到与开头配对的右括号即结束。
func split(list string) []string {
	var out []string
	depth, start := 0, 0
	for i, r := range list {
		switch r {
		case '(':
			depth++
		case ')':
			if depth == 0 {
				return append(out, list[start:i])
			}
			depth--
		case ',':
			if depth == 0 {
				out = append(out, list[start:i])
				start = i + 1
			}
		}
	}
	return append(out, list[start:])
}
