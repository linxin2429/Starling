// Package tenantlist 封装规则服务的后台租户发现。平台连接只读目录中的租户编号，
// 每类后台任务各有独立的 PG-28 审计周期，租户内的业务检查仍按原调度频率执行。
package tenantlist

import (
	"context"
	"errors"
	"time"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// Sources 对应同一执行副本的四个持续轮询入口。每个消费者只持有自己的 Source。
type Sources struct {
	Catalog, Workflow, Subscription, Archive Source
}

// Source 绑定入口的审计与候选访问，避免生产流量绕过开始审计。
type Source struct {
	platform *db.DB
	round    *audit.Round
}

// New 构造当前副本的租户发现器。时间由 recorder 的时钟提供。
func New(app, platform *db.DB, recorder *audit.Recorder, instance string) (*Sources, error) {
	if platform == nil || app == platform {
		return nil, errors.New("rule: 缺少独立租户发现连接池")
	}
	var s Sources
	for _, entry := range []struct {
		scope string
		dst   *Source
	}{
		{"catalog_refresh", &s.Catalog},
		{"workflow_dispatch", &s.Workflow},
		{"subscription_maintenance", &s.Subscription},
		{"archive_capacity", &s.Archive},
	} {
		round, err := audit.NewRound(audit.RoundOptions{
			App: app, Recorder: recorder, Instance: instance, Scope: entry.scope, Period: 15 * time.Second,
		})
		if err != nil {
			return nil, err
		}
		*entry.dst = Source{platform: platform, round: round}
	}
	return &s, nil
}

// Close 在四个轮询组件全部退出后、应用连接断开前结算余下的轮次。
func (s *Sources) Close(ctx context.Context) error {
	return errors.Join(s.Catalog.round.Close(ctx), s.Workflow.round.Close(ctx),
		s.Subscription.round.Close(ctx), s.Archive.round.Close(ctx))
}

// Tenants 在持续轮询中即使没有租户也会反复调用，跨过周期时由 Run 先结算再读。
// 不在调用者的事务中枚举租户。若起止审计不可用，不向调度器返回候选结果。
func (s *Source) Tenants(ctx context.Context, after string, limit int) ([]string, error) {
	if s == nil || s.round == nil {
		return nil, errorx.Unavailable(errorx.ReasonUnavailable, "租户发现未配置")
	}
	if _, inTx := db.TxFromContext(ctx); inTx || db.IsPlatform(ctx) {
		return nil, db.ErrTenantMismatch
	}
	if limit < 1 || limit > 500 {
		return nil, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "租户页大小非法")
	}
	var ids []string
	err := s.round.Run(ctx, func(scan context.Context) (int64, error) {
		var readErr error
		ids, readErr = page(scan, s.platform, after, limit)
		return int64(len(ids)), readErr
	})
	if err != nil {
		return nil, err
	}
	return ids, nil
}

// page 在独立的只读平台事务中取一页。若读后提交失败，已读取的数量只供审计，Tenants 拒绝返回名单。
func page(ctx context.Context, platform *db.DB, after string, limit int) ([]string, error) {
	var ids []string
	err := platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		ids = nil
		q := platform.Conn(ctx).Table("rule_catalog")
		if after != "" {
			q = q.Where("tenant_id > ?", after)
		}
		return db.MapError(q.Order("tenant_id").Limit(limit).Pluck("tenant_id", &ids).Error)
	}, db.ReadOnly())
	return ids, err
}
