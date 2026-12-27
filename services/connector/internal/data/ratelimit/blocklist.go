package ratelimit

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"

	"go.yaml.in/yaml/v3"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// 按前缀长度索引，连接判定次数只取决于不同前缀长度的个数。
type blocklist struct {
	digest   [sha256.Size]byte
	clients  map[biz.Key]struct{}
	networks map[int]map[netip.Prefix]struct{}
}

func parseList(data []byte) (*blocklist, error) {
	var doc *struct {
		CIDRs     []string `yaml:"cidrs"`
		ClientIDs []string `yaml:"client_ids"`
	}
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	if err := decoder.Decode(&doc); err != nil || doc == nil {
		return nil, errors.New("黑名单须为含 cidrs、client_ids 的 YAML 映射")
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return nil, errors.New("黑名单只允许一份 YAML 文档")
	}
	list := &blocklist{
		clients:  make(map[biz.Key]struct{}, len(doc.ClientIDs)),
		networks: make(map[int]map[netip.Prefix]struct{}),
	}
	for i, raw := range doc.ClientIDs {
		k, err := biz.ParseKey(raw)
		if err != nil {
			return nil, fmt.Errorf("黑名单 client_ids[%d]: %w", i, err)
		}
		list.clients[k] = struct{}{}
	}
	for i, raw := range doc.CIDRs {
		p, err := netip.ParsePrefix(raw)
		if err != nil {
			return nil, fmt.Errorf("黑名单 cidrs[%d] 非法", i)
		}
		if p.Addr().Is4In6() && p.Bits() >= 96 {
			p = netip.PrefixFrom(p.Addr().Unmap(), p.Bits()-96)
		}
		if list.networks[p.Bits()] == nil {
			list.networks[p.Bits()] = make(map[netip.Prefix]struct{})
		}
		list.networks[p.Bits()][p.Masked()] = struct{}{}
	}
	return list, nil
}

// Blocked 对本次查询使用同一份快照。
func (s *Store) Blocked(k biz.Key, ip netip.Addr) bool {
	list := s.blocklist.Load()
	if list == nil {
		return false
	}
	if _, ok := list.clients[k]; ok {
		return true
	}
	for bits, entries := range list.networks {
		if bits <= ip.BitLen() {
			if _, ok := entries[netip.PrefixFrom(ip, bits).Masked()]; ok {
				return true
			}
		}
	}
	return false
}

func (s *Store) reload() (bool, error) {
	path := s.settings.BlocklistPath
	dir, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return false, fmt.Errorf("打开黑名单目录: %w", err)
	}
	defer dir.Close()
	data, err := dir.ReadFile(filepath.Base(path))
	if err != nil {
		return false, fmt.Errorf("读取黑名单: %w", err)
	}
	digest := sha256.Sum256(data)
	if old := s.blocklist.Load(); old != nil && digest == old.digest {
		return false, nil
	}
	next, err := parseList(data)
	if err != nil {
		return false, err
	}
	next.digest = digest
	s.blocklist.Store(next)
	return true, nil
}

// Run 周期性检查黑名单，完整解析后才替换并通知会话管理器。
func (s *Store) Run(ctx context.Context, kick func()) error {
	if s.settings.BlocklistPath == "" {
		<-ctx.Done()
		return nil
	}
	ticker := s.clk.NewTicker(s.settings.BlocklistInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C():
			changed, err := s.reload()
			switch {
			case err != nil:
				s.metrics.Reloads.WithLabelValues("blocklist", "failed").Inc()
				s.log.Failure(ctx, "blocklist_reload", err)
			case changed:
				s.metrics.Reloads.WithLabelValues("blocklist", "ok").Inc()
				if kick != nil {
					kick()
				}
			}
		}
	}
}
