package catalog

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/quota"
	"github.com/linxin2429/Starling/pkg/ruleengine"
)

// GetRule 隐藏不属于当前租户或当前主体不可见的草稿。
func (c *Catalog) GetRule(ctx context.Context, a Actor, id string) (Rule, error) {
	return one(c.Rules(ctx, Query{Actor: a, ID: id, Limit: 1}))
}

// Rules 先按权限范围核对，再应用客户端分页。
func (c *Catalog) Rules(ctx context.Context, q Query) ([]Rule, error) {
	rows, err := filtered(ctx, q, c.store.Rules, func(ctx context.Context, r Rule) (bool, error) {
		if r.Creator != q.Actor.ID || r.Kind == "MANAGED" {
			return false, nil
		}
		if err := c.dependenciesVisible(ctx, q.Actor, r.Draft.Definition); err != nil {
			return false, err
		}
		bindings, err := c.store.Bindings(ctx, Query{Actor: q.Actor, RuleID: r.ID, Limit: 101})
		if err != nil {
			return false, err
		}
		if len(bindings) > 100 {
			return false, nil
		}
		for bIndex := range bindings {
			b := &bindings[bIndex]
			if err := c.visible(ctx, q.Actor, b.Selector); err != nil {
				return false, err
			}
		}
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	for i := range rows {
		_, rows[i].Diagnostics = rows[i].Draft.compile(ctx, ruleengine.Capabilities{
			Managed: rows[i].Kind == "MANAGED", Historical: rows[i].Draft.Definition.Trigger.Historical,
		}, c.engine)
	}
	return rows, nil
}

// SaveRule 保存完整编辑快照，允许图尚未闭合。源码加密在写事务外完成。
func (c *Catalog) SaveRule(ctx context.Context, ch Change, r Rule, scripts []Script) (Rule, error) {
	if r.Kind == "MANAGED" || r.Draft.Managed.PolicyID != "" {
		return Rule{}, ErrManaged
	}
	if !slices.Contains([]string{"SCENE", "FORWARD", "AGGREGATE"}, r.Kind) || !validName(r.DisplayName) ||
		utf8.RuneCountInString(r.Description) > 1024 || len(r.Draft.Raw) > 64<<10 {
		return Rule{}, invalid("规则名称、类别或资料大小不合法")
	}
	if err := r.Draft.checkFormat(c.engine.Advanced); err != nil {
		return Rule{}, err
	}
	r.Draft.RequiredCapabilities = slices.Clone(r.Draft.RequiredCapabilities)
	if err := c.dependenciesVisible(ctx, ch.Actor, r.Draft.Definition); err != nil {
		return Rule{}, err
	}
	revision, err := c.draftStamp(ctx, ch, r)
	if err != nil {
		return Rule{}, err
	}
	r.Stamp = revision
	if err := scriptDigests(&r.Draft, scripts); err != nil {
		return Rule{}, err
	}
	return c.commitDraft(ctx, ch, r, scripts)
}

func (c *Catalog) commitDraft(ctx context.Context, ch Change, r Rule, scripts []Script) (Rule, error) {
	var limit int64
	var err error
	if r.Revision == 1 {
		limit, err = c.access.TenantLimit(ctx, ch.TenantID, quota.RulesPerTenant)
		if err != nil {
			// Protect 可能独立提交首把租户数据密钥。取不到限额时只允许查重并返回旧响应。
			return mutate(ctx, c, ch, func(context.Context) (Rule, string, error) {
				return Rule{}, "", err
			})
		}
	}
	protected, err := c.store.Protect(ctx, ch.TenantID, r.ID, scripts)
	if err != nil {
		return Rule{}, err
	}
	_, r.Diagnostics = r.Draft.compile(ctx, ruleengine.Capabilities{}, c.engine)
	saved, err := mutate(ctx, c, ch, func(ctx context.Context) (Rule, string, error) {
		if err := c.store.SaveRule(ctx, r, false, limit); err != nil {
			return Rule{}, "", err
		}
		return r, r.ID, c.store.SaveScripts(ctx, r, protected)
	})
	if limit > 0 && c.metrics != nil && errorx.IsReason(err, errorx.ReasonQuotaExceeded) {
		c.metrics.QuotaRejected(ctx, quota.RulesPerTenant)
	}
	return saved, err
}

func (c *Catalog) draftStamp(ctx context.Context, ch Change, r Rule) (Stamp, error) {
	if r.ID == "" {
		return stamp(ch.Actor, c.now()), nil
	}
	current, err := c.GetRule(ctx, ch.Actor, r.ID)
	if err != nil {
		return Stamp{}, err
	}
	if r.Kind != current.Kind {
		return Stamp{}, invalid("规则类别不可变更")
	}
	if err := current.Draft.checkFormat(c.engine.Advanced); err != nil {
		return Stamp{}, err
	}
	// PATCH 合并使用的草稿和写入前复核的草稿必须同版。写入时仓储还会按前一修订做条件更新。
	if current.Draft.Definition.FormatVersion == 2 || r.Draft.Definition.FormatVersion == 2 {
		if r.Draft.Definition.FormatVersion != 2 || r.Revision != current.Revision {
			return Stamp{}, ErrConflict
		}
	}
	return current.edit(ch, c.now())
}

func validName(name string) bool {
	return strings.TrimSpace(name) != "" && utf8.RuneCountInString(name) <= 128
}

func scriptDigests(d *Draft, scripts []Script) error {
	if len(scripts) == 0 {
		return nil
	}
	if len(scripts) > 64 {
		return ErrBudget
	}
	known := map[string]bool{}
	for _, n := range d.Definition.Nodes {
		if n.Transform != nil {
			known[n.ID] = true
		}
	}
	d.Scripts = maps.Clone(d.Scripts)
	if d.Scripts == nil {
		d.Scripts = make(map[string]string)
	}
	for i, s := range scripts {
		if !known[s.NodeID] || s.Source == "" || len(s.Source) > 128<<10 {
			return invalid("脚本节点、大小或源码不合法")
		}
		sum := sha256.Sum256([]byte(s.Source))
		scripts[i].Digest = hex.EncodeToString(sum[:])
		d.Scripts[s.NodeID] = scripts[i].Digest
		delete(known, s.NodeID)
	}
	return nil
}

// DeleteRule 仅允许删除未启用且没有反向引用的草稿。
func (c *Catalog) DeleteRule(ctx context.Context, ch Change, id string) error {
	_, err := mutate(ctx, c, ch, func(ctx context.Context) (bool, string, error) {
		r, err := one(c.store.Rules(ctx, Query{Actor: ch.Actor, ID: id, Limit: 1}))
		if err != nil {
			return false, id, err
		}
		if r.Kind == "MANAGED" {
			return false, id, ErrManaged
		}
		if !ch.All && r.Creator != ch.ID {
			return false, id, ErrMissing
		}
		r.Stamp, err = r.edit(ch, c.now())
		if err != nil {
			return false, id, err
		}
		return true, id, c.store.SaveRule(ctx, r, true, 0)
	})
	return err
}
