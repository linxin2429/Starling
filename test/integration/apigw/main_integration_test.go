//go:build integration

// Package apigw 是 apigw 的服务级集成场景（apigw 设计文档第 16 节）：在进程内经 services/iam/server 与
// services/apigw/server 的公开入口启动真实的 iam 与 apigw，PostgreSQL、Valkey（开启 AOF）、NATS 由 testcontainers
// 提供，apigw 以与部署相同的 ACL 用户 apigw 连接 Valkey；全部业务调用经 apigw 的北向 REST，走通登录 → 管理操作 →
// 强制下线 → 分配角色后刷新 → 停用与启用租户（含代租户写）→ AK/SK 与禁用后失效。TestValkeyACL 单独确认该用户的
// 前缀隔离与 WAITAOF。
//
// 本包只作场景验收：test 模块的覆盖率只统计本模块，不计入 services/apigw 与 services/iam 的 cover-diff。
package apigw

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"

	"github.com/linxin2429/Starling/pkg/mq"
	pkgtestutil "github.com/linxin2429/Starling/pkg/testutil"
)

// apigwValkeyUser 是 apigw 的 Valkey ACL 用户；apigwACLRules 与 deploy/valkey/start.sh 中 apigw 一行（APP_CMDS 展开后）
// 保持一致，apigw 在场景中以该用户连接，ACL 约束下实际用到的命令都会被执行一遍。
const (
	apigwValkeyUser = "apigw"
	apigwACLRules   = "resetkeys ~iot:apigw:* ~iot:rl:apigw:* ~iot:nonce:apigw:* " +
		"+@all -@admin -@dangerous -keys -scan -randomkey resetchannels"
)

// 包级共享的依赖容器（TEST-26：每个测试包启动一次）。AUDIT 是 WorkQueue，同一 NATS 上的多个 iam 实例会互相抢
// durable iam-audit 的消息，因此本包只启动一组 iam 与 apigw。
var (
	pg      *pkgtestutil.Postgres
	valkey  *pkgtestutil.Valkey
	natsURL string
	// apigwValkeyPassword 是 TestMain 随机生成的 apigw ACL 用户口令。
	apigwValkeyPassword string
)

func TestMain(m *testing.M) {
	os.Exit(runMain(m))
}

func runMain(m *testing.M) int {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var err error
	if pg, err = pkgtestutil.StartPostgres(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = pg.Terminate() }()
	if valkey, err = pkgtestutil.StartValkey(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = valkey.Terminate() }()
	if err := enableAOF(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := createACLUser(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	nc, err := tcnats.Run(ctx, pkgtestutil.NATSImage, testcontainers.WithCmd("-js"), pkgtestutil.NATSReady())
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = testcontainers.TerminateContainer(nc) }()
	if natsURL, err = nc.ConnectionString(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := ensureStreams(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return m.Run()
}

// enableAOF 开启 appendonly 并等待首次重写完成：apigw 的消费者在 ack 前执行 WAITAOF（ADR-0031 约定 7），
// AOF 关闭时消费停滞。
func enableAOF(ctx context.Context) error {
	c := redis.NewClient(&redis.Options{Addr: valkey.Addr, Password: valkey.Password})
	defer func() { _ = c.Close() }()
	if err := c.ConfigSet(ctx, "appendonly", "yes").Err(); err != nil {
		return fmt.Errorf("开启 AOF: %w", err)
	}
	for {
		info, err := c.Info(ctx, "persistence").Result()
		if err != nil {
			return fmt.Errorf("读取 AOF 状态: %w", err)
		}
		if strings.Contains(info, "aof_enabled:1") && strings.Contains(info, "aof_rewrite_in_progress:0") &&
			!strings.Contains(info, "aof_rewrite_scheduled:1") {
			return nil
		}
		select {
		case <-ctx.Done():
			return errors.Join(errors.New("等待 AOF 重写完成超时"), ctx.Err())
		case <-time.After(50 * time.Millisecond): // 等待容器内的 AOF 重写（外部进程）
		}
	}
}

// createACLUser 以随机口令创建 apigw 的 ACL 用户（规则见 apigwACLRules）。
func createACLUser(ctx context.Context) error {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return fmt.Errorf("生成 apigw 口令: %w", err)
	}
	apigwValkeyPassword = hex.EncodeToString(b)
	c := redis.NewClient(&redis.Options{Addr: valkey.Addr, Password: valkey.Password})
	defer func() { _ = c.Close() }()
	args := []any{"ACL", "SETUSER", apigwValkeyUser, "on", ">" + apigwValkeyPassword}
	for _, r := range strings.Fields(apigwACLRules) {
		args = append(args, r)
	}
	if err := c.Do(ctx, args...).Err(); err != nil {
		return fmt.Errorf("创建 ACL 用户 %s: %w", apigwValkeyUser, err)
	}
	return nil
}

// ensureStreams 按 pkg/mq 的定义创建 DOMAIN / AUDIT / DLQ（部署中由 iotctl nats init 完成，iam 与 apigw 启动时只校验）。
func ensureStreams(ctx context.Context) error {
	c, err := nats.Connect(natsURL)
	if err != nil {
		return fmt.Errorf("连接 NATS: %w", err)
	}
	defer c.Close()
	js, err := jetstream.New(c)
	if err != nil {
		return fmt.Errorf("创建 JetStream 客户端: %w", err)
	}
	return mq.EnsureStreams(ctx, js, mq.DomainStream(mq.StreamOptions{}), mq.AuditStream(mq.StreamOptions{}),
		mq.DLQStream(mq.StreamOptions{}))
}
