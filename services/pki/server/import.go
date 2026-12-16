package server

import (
	"context"
	"errors"
	"fmt"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/pki/conf"
	"github.com/linxin2429/Starling/services/pki/internal/data"
)

// ImportCA 是受限运维入口。只建立导入账号的单连接，不启动监听或加载服务身份。
func ImportCA(ctx context.Context, path, dir string) error {
	if dir == "" {
		return errors.New("pki: import-ca 需要 --dir")
	}
	cfg, err := conf.LoadImport(path)
	if err != nil {
		return err
	}
	kms, err := crypto.NewKMS(cfg.KMS, nil)
	if err != nil {
		return fmt.Errorf("pki: 创建导入 KMS: %w", err)
	}
	pool, err := db.Open(ctx, cfg.DB)
	if err != nil {
		return fmt.Errorf("pki: 导入数据库连接: %w", err)
	}
	defer pool.Close()
	return data.ImportCA(ctx, pool, kms, clock.Real(), dir, caGuard(cfg.App))
}

func caGuard(c app.Config) data.CAGuard {
	if !c.StrictSecrets() {
		return nil
	}
	return c.DevSecretSHA256.AddTo(conf.SecretPolicy()).CheckCA
}
