// Package purge 嵌入本服务清理清单，供迁移授权及逐表检查共用。
package purge

import (
	"context"
	_ "embed"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/purge"
)

//go:embed manifest.yaml
var manifest string

// Manifest 解析本服务的清理清单。
func Manifest() (purge.Manifest, error) {
	return purge.ParseManifest([]byte(manifest))
}

// SyncGrants 仅在升级至当前版本时同步权限，指定历史版本可能缺少表。
func SyncGrants(ctx context.Context, args []string, cfg db.Config, app string) error {
	if len(args) != 1 || args[0] != db.MigrateUp {
		return nil
	}
	return purge.SyncGrants(ctx, cfg, app, manifest)
}
