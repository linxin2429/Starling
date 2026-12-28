// Package rollout 固定一次部署中获准启用业务动作的租户。它只收窄服务已有权限。
package rollout

import (
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
)

// Config 是所有参与发布的进程共用的两份清单。空清单关闭对应能力。
type Config struct {
	// Internal 是按逗号分隔的租户 UUID，允许发布、触发与新的内部动作。
	Internal string `koanf:"internal"`
	// External 允许对外产生效果，必须是 Internal 的子集。
	External string `koanf:"external"`
}

// Gate 是进程启动时核对过的只读授权范围。零值关闭所有新动作。
type Gate struct {
	internal tenants
	external tenants
}

type tenants struct {
	all bool
	ids map[uuid.UUID]struct{}
}

// Validate 在加载配置时拒绝未知环境、通配误用和外发范围扩大。
func (c Config) Validate(env string) error {
	_, err := c.Compile(env)
	return err
}

// Compile 一次性编译名单。服务按租户使用固定决定，不对同一租户随机分流。
func (c Config) Compile(env string) (Gate, error) {
	local := env == "dev" || env == "test"
	if !local && env != "staging" && env != "prod" {
		return Gate{}, errors.New("rollout: 未知运行环境")
	}
	internal, err := parse(c.Internal, local)
	if err != nil {
		return Gate{}, fmt.Errorf("rollout.internal: %w", err)
	}
	external, err := parse(c.External, local)
	if err != nil {
		return Gate{}, fmt.Errorf("rollout.external: %w", err)
	}
	if !external.subsetOf(internal) {
		return Gate{}, errors.New("rollout.external: 仅允许已获内部授权的租户")
	}
	return Gate{internal: internal, external: external}, nil
}

// Internal 检查能否为租户开启新的内部动作。读取历史、停用和结果对账不受该清单控制。
func (g Gate) Internal(tenantID uuid.UUID) bool {
	return g.internal.contains(tenantID)
}

// External 检查能否为租户发起新的外部效果。调用方仍需核对收件方、端点及短期许可。
func (g Gate) External(tenantID uuid.UUID) bool {
	return g.external.contains(tenantID)
}

func (t tenants) contains(id uuid.UUID) bool {
	_, ok := t.ids[id]
	return id != uuid.Nil && (t.all || ok)
}

func (t tenants) subsetOf(other tenants) bool {
	if t.all {
		return other.all
	}
	for id := range t.ids {
		if !other.contains(id) {
			return false
		}
	}
	return true
}

func parse(raw string, local bool) (tenants, error) {
	if raw == "" {
		return tenants{}, nil
	}
	if raw == "*" && local {
		return tenants{all: true}, nil
	}
	out := tenants{ids: make(map[uuid.UUID]struct{})}
	for part := range strings.SplitSeq(raw, ",") {
		id, err := uuid.Parse(part)
		if err != nil || id == uuid.Nil || part != id.String() {
			return tenants{}, errors.New("需要逗号分隔的非零小写规范 UUID，只有 dev、test 可用单独的星号")
		}
		if out.contains(id) {
			return tenants{}, errors.New("重复的租户")
		}
		out.ids[id] = struct{}{}
	}
	return out, nil
}
