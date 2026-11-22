// Package weakpw 是内嵌的常见弱口令表（设计文档第 14 节，ASVS 2.1.7）：口令策略总是拒绝命中该表的口令。
// 数据来源、许可证与处理方式见同目录的 SOURCE.md；表中只保留 8～128 个字符（策略允许的长度）的条目，统一小写。
package weakpw

import (
	"bufio"
	"bytes"
	"compress/gzip"
	_ "embed" // 内嵌弱口令表
	"errors"
	"fmt"
	"strings"
)

//go:embed weak_passwords.txt.gz
var weakPasswordsGz []byte

// List 是加载后的弱口令集合（不可变，可并发使用），实现 biz.WeakPasswordChecker。
type List struct {
	set map[string]struct{}
}

// Load 解压并加载内嵌的弱口令表；数据损坏时返回错误（启动失败，不静默降级）。
func Load() (*List, error) {
	return parse(weakPasswordsGz)
}

// parse 解析 gzip 压缩、每行一个口令的列表（空行忽略，统一转为小写）。
func parse(gz []byte) (*List, error) {
	zr, err := gzip.NewReader(bytes.NewReader(gz))
	if err != nil {
		return nil, fmt.Errorf("weakpw: 解压弱口令表: %w", err)
	}
	defer zr.Close()
	l := &List{set: make(map[string]struct{}, 1<<16)}
	sc := bufio.NewScanner(zr)
	for sc.Scan() {
		if w := strings.ToLower(strings.TrimSpace(sc.Text())); w != "" {
			l.set[w] = struct{}{}
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("weakpw: 读取弱口令表: %w", err)
	}
	if len(l.set) == 0 {
		return nil, errors.New("weakpw: 弱口令表为空")
	}
	return l, nil
}

// Len 返回条目数。
func (l *List) Len() int { return len(l.set) }

// IsWeak 实现 biz.WeakPasswordChecker：按小写比较口令是否在表中（不去除首尾空白，空白也是口令的一部分）。
func (l *List) IsWeak(password string) bool {
	_, ok := l.set[strings.ToLower(password)]
	return ok
}
