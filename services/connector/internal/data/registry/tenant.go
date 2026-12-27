package registry

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

const tenantsKey = "iot:node:tenants"

//go:embed lua/tenant_merge.lua
var tenantMerge string

// Tenant 同时查询租户和首次全量同步标记。任一缺失都按状态未知处理。
func (r *Registry) Tenant(ctx context.Context, id uuid.UUID) (biz.Tenant, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.OpTimeout)
	defer cancel()
	fields, err := r.client.HMGet(ctx, tenantsKey, idgen.Compact(id), "_synced").Result()
	if err != nil {
		return biz.Tenant{}, false, fmt.Errorf("registry: 读取租户状态: %w", err)
	}
	if len(fields) != 2 || fields[0] == nil || fields[1] == nil {
		return biz.Tenant{}, false, nil
	}
	value, _ := fields[0].(string)
	tenant, err := parseTenant(id, value)
	return tenant, err == nil, err
}

func parseTenant(id uuid.UUID, value string) (biz.Tenant, error) {
	state, rev, ok := strings.Cut(value, ":")
	n, err := strconv.ParseInt(rev, 10, 64)
	if !ok || (state != "1" && state != "2") || err != nil || n <= 0 {
		return biz.Tenant{}, errors.New("registry: 租户状态或版本损坏")
	}
	return biz.Tenant{ID: id, Version: n, Enabled: state == "1"}, nil
}

// MergeTenants 按版本合并事件或同步页。只有来自 iam 的全量状态允许 maxJump 为零。
func (r *Registry) MergeTenants(ctx context.Context, list []biz.Tenant, maxJump int64) ([]biz.Merge, error) {
	if len(list) == 0 {
		return nil, nil
	}
	args := []any{maxJump}
	for _, t := range list {
		if t.ID == uuid.Nil || t.Version <= 0 {
			return nil, errors.New("registry: 租户 ID 或版本无效")
		}
		state := 2
		if t.Enabled {
			state = 1
		}
		args = append(args, idgen.Compact(t.ID), state, t.Version)
	}
	cmd, err := r.persist(ctx, tenantsKey, tenantMerge, []string{tenantsKey}, args...)
	if err != nil {
		return nil, err
	}
	fields, err := cmd.StringSlice()
	if err != nil {
		return nil, fmt.Errorf("registry: 租户合并返回: %w", err)
	}
	if len(fields) != 2*len(list) {
		return nil, errors.New("registry: 租户合并条数不符")
	}
	results := make([]biz.Merge, len(list))
	for i, t := range list {
		result := fields[i*2]
		actual := biz.Tenant{ID: t.ID}
		if result != biz.RejectedJump || fields[i*2+1] != "0:0" {
			actual, err = parseTenant(t.ID, fields[i*2+1])
			if err != nil {
				return nil, err
			}
		}
		results[i] = biz.Merge{Tenant: actual, Result: result}
	}
	return results, nil
}

// MarkSynced 在全量对账全部分页均持久化后记录时间，作为恢复消费的覆盖依据。
func (r *Registry) MarkSynced(ctx context.Context, at time.Time) error {
	const mark = "return redis.call('HSET',KEYS[1],'_synced',ARGV[1])"
	_, err := r.persist(ctx, tenantsKey, mark, []string{tenantsKey}, at.UnixMilli())
	return err
}

// LastSync 返回最近一次完整对账的时间，没有同步过时返回零值。
func (r *Registry) LastSync(ctx context.Context) (time.Time, error) {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.OpTimeout)
	defer cancel()
	n, err := r.client.HGet(ctx, tenantsKey, "_synced").Int64()
	if errors.Is(err, redis.Nil) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("registry: 读取对账时间: %w", err)
	}
	return time.UnixMilli(n).UTC(), nil
}
