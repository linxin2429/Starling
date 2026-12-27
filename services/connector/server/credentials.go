package server

import (
	"context"
	"errors"
	"fmt"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/connector/conf"
)

func connect(ctx context.Context, a *app.App, node string, cfg *conf.Config) (*mq.Conn, error) {
	opts := []mq.Option{mq.WithLogger(a.Logger()), mq.WithRegisterer(a.Metrics()), mq.WithClock(a.Clock())}
	c := cfg.NATS
	if cfg.NATSSigning.Seed != "" {
		token, user, err := mint(cfg.NATSSigning, node)
		if err != nil {
			return nil, fmt.Errorf("connector: 创建节点身份: %w", err)
		}
		// 签名只在握手与重连时使用；连接先关，随后销毁当前进程独有的临时用户私钥。
		a.OnStop("nats-user", func(context.Context) error { user.Wipe(); return nil })
		c.User = ""
		opts = append(opts, mq.WithNATSOptions(nats.UserJWT(func() (string, error) { return token, nil }, user.Sign)))
	}
	conn, err := mq.Connect(ctx, c, opts...)
	if err != nil {
		return nil, fmt.Errorf("connector: 连接 NATS: %w", err)
	}
	return conn, nil
}

// 权限完全由账号 scoped signing key 的模板约束，用户声明只设置签发账号和不可复用的节点名。
func mint(cfg conf.NATSSigning, node string) (string, nkeys.KeyPair, error) {
	signer, err := nkeys.FromSeed([]byte(cfg.Seed))
	if err != nil {
		return "", nil, errors.New("无效的节点签发密钥")
	}
	defer signer.Wipe()
	user, err := nkeys.CreateUser()
	if err != nil {
		return "", nil, err
	}
	key, err := user.PublicKey()
	if err != nil {
		user.Wipe()
		return "", nil, err
	}
	claims := jwt.NewUserClaims(key)
	claims.Name = node
	claims.IssuerAccount = cfg.Account
	claims.SetScoped(true)
	token, err := claims.Encode(signer)
	if err != nil {
		user.Wipe()
		return "", nil, errors.New("节点签名失败")
	}
	return token, user, nil
}
