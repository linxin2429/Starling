// Package outboxops 供 iotctl 在单个服务和租户范围内预览、恢复已隔离的 outbox 事件。
package outboxops

import (
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/apps/iotctl/internal/pgconn"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// Config 是受限的服务数据库连接，独立于 pg init 的管理账号。
type Config struct {
	DSN      string `koanf:"dsn" secret:"dsn"`
	Password string `koanf:"password" secret:"optional"`
}

func (c Config) connection(service string, strict bool) (db.Config, error) {
	if strings.TrimSpace(c.Password) == "" || strings.ContainsRune(c.Password, 0) {
		return db.Config{}, errors.New("outbox: 口令仅允许通过 IOT_IOTCTL_OUTBOX__PASSWORD_FILE 提供")
	}
	u, err := pgconn.ParseURL(c.DSN, "iot_"+service, strict)
	if err != nil {
		return db.Config{}, fmt.Errorf("outbox: %w", err)
	}
	if u.User.Username() != service+"_app" {
		return db.Config{}, fmt.Errorf("outbox: 仅允许使用 %s_app 账号", service)
	}
	cfg := db.DefaultConfig("iotctl-outbox-requeue")
	cfg.DSN, cfg.Password = u.String(), c.Password
	cfg.MaxConns = 1
	// 语句均在显式事务中。让 pgx 识别 UUID 数组类型，不依赖跨事务的命名预备语句。
	cfg.QueryExecMode = db.QueryExecModeDescribeExec
	return cfg, nil
}

// Request 定义重投范围。All 只覆盖指定租户或 tenant_id 为空的平台事件。
type Request struct {
	Service  string
	TenantID string
	Platform bool
	IDs      []string
	All      bool
	Execute  bool
	Operator string
}

const maxBatch = 1000

func (r Request) validate() ([]uuid.UUID, error) {
	switch r.Service {
	case "iam", "product", "device", "pki", "command", "scheduler", "data":
	default:
		return nil, errors.New("outbox: --service 必须为 iam、product、device、pki、command、scheduler 或 data")
	}
	if r.Platform == (r.TenantID != "") {
		return nil, errors.New("outbox: 必须且只能指定 --tenant-id 或 --platform")
	}
	if !r.Platform {
		if _, err := parseID(r.TenantID); err != nil {
			return nil, fmt.Errorf("outbox: --tenant-id %w", err)
		}
	}
	if r.All == (len(r.IDs) != 0) {
		return nil, errors.New("outbox: 必须且只能指定 --id 或 --all")
	}
	if len(r.IDs) > maxBatch {
		return nil, fmt.Errorf("outbox: 一次最多指定 %d 个 ID", maxBatch)
	}
	const actor = `^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$`
	if (r.Execute || r.Operator != "") && !regexp.MustCompile(actor).MatchString(r.Operator) {
		return nil, errors.New("outbox: 执行需指定 --operator，限 1～64 位字母、数字和 ._-，以字母或数字开头")
	}
	return parseIDs(r.IDs)
}

// parseID 与现有 idgen、outbox.Requeue 使用相同的 UUID 类型和版本约定，不回显原始输入。
func parseID(raw string) (uuid.UUID, error) {
	id, err := idgen.Parse(raw)
	if err != nil || !strings.EqualFold(raw, id.String()) || id.Version() != 7 || id.Variant() != uuid.RFC4122 {
		return uuid.Nil, errors.New("应为标准 36 位 UUIDv7")
	}
	return id, nil
}

func parseIDs(values []string) ([]uuid.UUID, error) {
	ids := make([]uuid.UUID, 0, len(values))
	seen := make(map[uuid.UUID]bool, len(values))
	for _, raw := range values {
		id, err := parseID(raw)
		if err != nil {
			return nil, fmt.Errorf("outbox: --id %w", err)
		}
		if seen[id] {
			return nil, errors.New("outbox: --id 不可重复")
		}
		seen[id] = true
		ids = append(ids, id)
	}
	return ids, nil
}
