package conf

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/iamclient"
)

// Validate 保证迁移凭据与业务、跨租户枚举凭据独立。
func (m MigrateConfig) Validate() error {
	if m.AppRole == m.PlatformRole || m.AllowPlatform {
		return errors.New("alarm: 迁移账号或角色不合法")
	}
	return errors.Join(m.Config.Validate(), db.ValidateIdentifier(m.AppRole), db.ValidateIdentifier(m.PlatformRole))
}

// Validate 拒绝低于最短保留期或超出时间范围的配置。
func (r RetentionConfig) Validate() error {
	return errors.Join(bound("retention.records", r.Records, 180, 3650),
		bound("retention.signals", r.Signals, 30, 3650),
		bound("retention.schedule", r.Schedule, 90, 3650), bound("retention.changes", r.Changes, 30, 3650))
}

func bound[T ~int | ~int32 | ~int64](name string, v, minVal, maxVal T) error {
	if v < minVal || v > maxVal {
		return fmt.Errorf("alarm: %s 须在 %v 至 %v 之间", name, minVal, maxVal)
	}
	return nil
}

// Validate 在建立连接和监听端口前检查运行参数及凭据。
func (c Config) Validate() error {
	return errors.Join(c.validateRepairs(), c.Rollout.Validate(c.App.Env), c.App.Validate(), c.DB.Validate(),
		c.DBPlatform.Validate(), c.DEKDB.Validate(), c.NATS.Validate(),
		c.Outbox.Validate(), c.Leader.Validate(), c.KMS.Validate(c.IsProd()), c.OSS.Validate(), c.Retention.Validate(),
		c.validateTokens(), c.validateInternal(), c.validatePools(), c.validateClients(),
		c.validateQuotas(), c.validateWorkers())
}

func (c Config) validatePools() error {
	if !c.DBPlatform.AllowPlatform || c.DB.AllowPlatform || c.DEKDB.AllowPlatform || c.DB.DSN == c.DBPlatform.DSN ||
		c.DEKDB.DSN == c.DBPlatform.DSN {
		return errors.New("alarm: 平台池须使用独立只读身份")
	}
	if c.DB.MaxConns < 24 || c.DBPlatform.MaxConns < 2 || c.DEKDB.MaxConns < 1 {
		return errors.New("alarm: 连接预算不足")
	}
	if c.App.Shutdown.Timeout < 120*time.Second {
		return errors.New("alarm: 退出预算须覆盖导出、两次结算及连接关闭")
	}
	if c.Envelope.CacheSize < 1 || c.Envelope.CacheTTL <= 0 || c.Envelope.LoadTimeout <= 0 {
		return errors.New("alarm: 数据密钥缓存或加载时限无效")
	}
	return nil
}

func (c Config) validateClients() error {
	if c.GRPC.Addr == "" || c.GRPC.GracefulTimeout <= 0 {
		return errors.New("alarm: gRPC 地址或优雅退出时限无效")
	}
	for name, p := range map[string]grpcx.ClientConfig{
		"device": c.Device, "iam": c.IAM, "product": c.Product,
		"rule": c.Rule, "notify": c.Notify, "scheduler": c.Scheduler,
	} {
		if p.Target == "" || p.Timeout <= 0 || p.MaxAttempts != 1 {
			return fmt.Errorf("alarm: %s 须有目标、正超时且禁用透明重试", name)
		}
	}
	return nil
}

func (c Config) validateTokens() error {
	pt := c.PrincipalToken
	if pt.Issuer == "" || pt.TTL <= 0 || pt.TTL > time.Minute || pt.Leeway < 0 ||
		pt.Audience != authn.DefaultPrincipalTokenConfig().Audience {
		return errors.New("alarm: 入站令牌参数无效")
	}
	if _, _, err := authn.NewVerifierKeys(pt.Keys); err != nil {
		return fmt.Errorf("alarm: principal_token.keys: %w", err)
	}
	if _, err := c.ServiceToken.KeySet(); err != nil {
		return fmt.Errorf("alarm: service_token.keys: %w", err)
	}
	if len(c.Pagination.Key) < 32 || c.Pagination.PreviousKey != "" && len(c.Pagination.PreviousKey) < 32 {
		return errors.New("alarm: 分页密钥至少 32 字节")
	}
	return nil
}

func (c Config) validateInternal() error {
	trusted := map[string]bool{}
	for _, key := range c.PrincipalToken.Keys {
		switch key.Service {
		case "rule", "notify":
			if !slices.Equal(key.PrincipalTypes, []string{"service"}) {
				return errors.New("alarm: 内部服务仅允许签发 SERVICE 主体")
			}
		case "apigw":
		default:
			return errors.New("alarm: 只允许 apigw、rule 与 notify 的验证公钥")
		}
		trusted[key.Service] = true
	}
	if !trusted["apigw"] {
		return errors.New("alarm: 缺少 apigw 入站公钥")
	}
	allowed := callers()
	for svc, permissions := range c.Internal.Callers {
		if !trusted[svc] || len(allowed[svc]) == 0 {
			return fmt.Errorf("alarm: internal.callers.%s 缺少有效身份", svc)
		}
		for _, p := range permissions {
			if !slices.Contains(allowed[svc], p) {
				return fmt.Errorf("alarm: internal.callers.%s 不能授予 %s", svc, p)
			}
		}
	}
	return nil
}

func (c Config) validateWorkers() error {
	g, w, s, t := c.Grant, c.Worker, c.Signal, c.Timer
	return errors.Join(
		bound("grant.renew_interval", g.RenewInterval, time.Millisecond, min(iamclient.GrantRefreshInterval, g.MaxAge)),
		bound("grant.max_age", g.MaxAge, time.Millisecond, iamclient.GrantLifetime),
		bound("grant.dispatch_ttl", g.DispatchTTL, time.Millisecond, min(iamclient.GrantTimeout, g.MaxAge)),
		bound("worker.claim_size", w.ClaimSize, 1, 500), bound("worker.lease", w.Lease, time.Second, time.Minute),
		bound("worker.idle_poll", w.IdlePoll, time.Millisecond, w.Lease/2),
		bound("signal.max_bytes", s.MaxBytes, 1, 16<<10), bound("signal.max_gap_per_key", s.MaxGapPerKey, 1, 128),
		bound("signal.max_waiting_per_tenant", s.MaxWaitingPerTenant, 1, 10000),
		bound("signal.reconcile_after", s.ReconcileAfter, time.Millisecond, s.ManualAfter-time.Millisecond),
		bound("signal.manual_after", s.ManualAfter, time.Second, 24*time.Hour),
		bound("timer.batch_size", t.BatchSize, 1, 500), bound("timer.overdue_grace",
			t.OverdueGrace, time.Second, time.Minute))
}

func (c Config) validateQuotas() error {
	q, s := c.Quota, c.Storm
	if s.Window%time.Second != 0 {
		return errors.New("alarm: 风暴窗口必须是整秒")
	}
	return errors.Join(bound("quota.policies", q.Policies, 1, 1000), bound("quota.overrides_per_policy",
		q.OverridesPerPolicy, 1, 500),
		bound("quota.active_exports", q.ActiveExports, 1, 3), bound("quota.exports_per_day", q.ExportsPerDay, 1, 20),
		bound("export.max_rows", c.Export.MaxRows, 1, 100000), bound("storm.max_members", s.MaxMembers, 2, 1000),
		bound("storm.threshold", s.Threshold, 2, s.MaxMembers), bound("storm.window",
			s.Window, 5*time.Second, 300*time.Second))
}

func (c Config) validateRepairs() error {
	if len(c.Repairs) > 64 {
		return errors.New("alarm: 单次通知补偿最多登记 64 份审批")
	}
	ids, targets := map[string]bool{}, map[string]bool{}
	for idx := range c.Repairs {
		v := &c.Repairs[idx]
		if v.Validate() != nil || ids[v.ApprovalID] || targets[v.OriginalMid] {
			return fmt.Errorf("alarm: repairs[%d] 审批无效或引用重复", idx)
		}
		ids[v.ApprovalID], targets[v.OriginalMid] = true, true
	}
	return nil
}
