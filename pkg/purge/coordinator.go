// Package purge 提供归属服务共用的清理编排、核实与回执。
package purge

import (
	"context"
	_ "embed" // 编排侧 goose 迁移模板
	"errors"
	"fmt"
	"slices"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
)

//go:embed coordinator.sql
var coordinatorDDL string

// CoordinatorSchema 由归属服务在迁移事务内执行，并且只向应用账号授予读写权限。
func CoordinatorSchema(app, platform, deleter string) (string, error) {
	if err := validatePurgeRoles(app, platform, deleter); err != nil {
		return "", err
	}
	const tables = "purge_run, purge_receipt"
	return coordinatorDDL + "REVOKE ALL ON " + tables + " FROM PUBLIC, " + platform + ", " + deleter + ", " + app +
		";\nGRANT SELECT, INSERT, UPDATE, DELETE ON " + tables + " TO " + app + ";\n", nil
}

// CoordinatorConfig 是编排器的调度和保留配置。
type CoordinatorConfig struct {
	PollInterval         time.Duration
	ResendMin            time.Duration
	ResendMax            time.Duration
	RunRetention         time.Duration
	BackupRetention      time.Duration
	ProductCheckInterval time.Duration
	DeviceWaitTimeout    time.Duration
}

// DefaultCoordinatorConfig 返回设计中的默认值，生产备份期限由部署方提供。
func DefaultCoordinatorConfig() CoordinatorConfig {
	return CoordinatorConfig{
		PollInterval: 10 * time.Second, ResendMin: 10 * time.Minute, ResendMax: time.Hour,
		RunRetention: 90 * 24 * time.Hour, ProductCheckInterval: 10 * time.Minute, DeviceWaitTimeout: 24 * time.Hour,
	}
}

func (cfg CoordinatorConfig) validate() error {
	switch {
	case cfg.PollInterval < time.Second || cfg.PollInterval > 5*time.Minute:
		return errors.New("purge: poll_interval 须在 1 秒到 5 分钟之间")
	case cfg.ResendMin < time.Second || cfg.ResendMax > 24*time.Hour || cfg.ResendMin > cfg.ResendMax:
		return errors.New("purge: 重发间隔须满足 1 秒 ≤ resend_min ≤ resend_max ≤ 24 小时")
	case cfg.RunRetention <= 0 || cfg.BackupRetention < 0 || cfg.RunRetention < cfg.BackupRetention:
		return errors.New("purge: 运行记录保留期必须覆盖备份保留期")
	case cfg.ProductCheckInterval < time.Second || cfg.DeviceWaitTimeout < time.Second:
		return errors.New("purge: 产品检查间隔与等待超时不得小于 1 秒")
	default:
		return nil
	}
}

// CoordinatorOptions 注入本服务的应用库及归属方特有的操作。
type CoordinatorOptions struct {
	Service string
	DB      *db.DB
	Clock   clock.Clock
	IDs     idgen.Generator
	Config  CoordinatorConfig
	// ProductEmpty 在事务外检查 tenantID、productID 下是否已无未删除的设备。
	ProductEmpty func(ctx context.Context, tenantID, productID uuid.UUID) (bool, error)
	// CompleteTenant 与最后一份回执同事务，将租户置为已注销并保存证明摘要。
	CompleteTenant func(ctx context.Context, purgeID uuid.UUID, round int32) error
}

// Coordinator 只允许操作所属服务对应的范围。阶段从 1 开始。
type Coordinator struct {
	opts      CoordinatorOptions
	scope     commonv1.PurgeScope
	scopeName string
	entity    string
	stages    [][]string
	writer    *outbox.Writer
	recorder  *audit.Recorder
}

// NewCoordinator 建立编排器。参与方与顺序由清理设计第 4.3 节固定，不能通过配置跳过。
func NewCoordinator(opts CoordinatorOptions) (*Coordinator, error) {
	if err := opts.Config.validate(); err != nil {
		return nil, err
	}
	if opts.DB == nil || opts.Clock == nil || opts.IDs == nil {
		return nil, errors.New("purge: 编排器缺少数据库、时钟或 ID 生成器")
	}
	c := &Coordinator{opts: opts}
	switch opts.Service {
	case "device":
		c.scope = commonv1.PurgeScope_PURGE_SCOPE_DEVICE_BATCH
	case "product":
		if opts.ProductEmpty == nil {
			return nil, errors.New("purge: 产品编排器缺少设备检查")
		}
		c.scope = commonv1.PurgeScope_PURGE_SCOPE_PRODUCT
	case "iam":
		if opts.CompleteTenant == nil {
			return nil, errors.New("purge: 租户编排器缺少完成事务")
		}
		c.scope = commonv1.PurgeScope_PURGE_SCOPE_TENANT
	default:
		return nil, fmt.Errorf("purge: 未知编排服务 %q", opts.Service)
	}
	route := jobRoute(c.scope)
	c.scopeName, c.entity, c.stages = route.name, route.entity, route.stages
	c.writer = outbox.NewWriter(outbox.WriterOptions{Service: opts.Service, Clock: opts.Clock, IDs: opts.IDs})
	recorder, err := audit.NewRecorder(opts.Service, c.writer, audit.WithClock(opts.Clock))
	if err != nil {
		return nil, err
	}
	c.recorder = recorder
	return c, nil
}

func (c *Coordinator) stageOf(caller string) int {
	for i, group := range c.stages {
		if slices.Contains(group, caller) {
			return i + 1
		}
	}
	return 0
}

// NewRun 由业务事务从已删除对象或到期申请中生成。ID 由调用方生成并在该事务中标记到业务行。
type NewRun struct {
	ID          uuid.UUID
	TenantID    uuid.UUID
	ProductID   uuid.UUID
	ProductKey  string
	DeviceIDs   []uuid.UUID
	RequestTime time.Time
}

func (c *Coordinator) validateRun(ctx context.Context, target NewRun) error {
	tenant, _ := db.TenantFrom(ctx)
	if tenant != target.TenantID.String() || target.TenantID == uuid.Nil || tenant == audit.PlatformTenantID {
		return db.ErrTenantMismatch
	}
	if target.ID.Version() != 7 || target.RequestTime.IsZero() {
		return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "缺少清理编号或删除请求时间")
	}
	m := &commonv1.ResolvePurgeResponse{
		State: commonv1.ResolvePurgeResponse_STATE_RUNNING, Scope: c.scope, Round: 1,
		RequestTime: timestamppb.New(target.RequestTime), ProductKey: target.ProductKey,
	}
	if target.ProductID != uuid.Nil {
		m.ProductId = target.ProductID.String()
	}
	for _, id := range target.DeviceIDs {
		if id == uuid.Nil {
			return errorx.InvalidField("device_ids", "不能含空设备编号")
		}
		m.DeviceIds = append(m.DeviceIds, id.String())
	}
	if err := protovalidate.Validate(m); err != nil {
		return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "清理目标与范围不符").WithCause(err)
	}
	return nil
}

// Create 在业务租户事务内建立运行记录与第一轮回执。产品在设备数归零后才发布。
func (c *Coordinator) Create(ctx context.Context, target NewRun) error {
	if err := c.validateRun(ctx, target); err != nil {
		return err
	}
	_, ok := c.opts.DB.Tx(ctx)
	if !ok {
		return errors.New("purge: 创建清理必须加入业务事务")
	}
	// 运行表没有 RLS。嵌套入口还会比较外层事务已设置的租户，防止只替换 ctx 后串租户写入。
	return c.opts.DB.InTx(ctx, func(ctx context.Context) error { return c.create(ctx, target) })
}

func (c *Coordinator) create(ctx context.Context, target NewRun) error {
	tx := c.opts.DB.Conn(ctx)
	now := c.opts.Clock.Now()
	r := runRow{ID: target.ID, TenantID: target.TenantID, Stage: 1, Round: 1, FirstRound: 1, Attempt: 1}
	state := "running"
	next := c.firstCheck(1, now)
	var started *time.Time
	if c.scopeName == "product" {
		state, r.Stage, next = "waiting", 0, now
	} else {
		started = &now
	}
	err := tx.Exec(`INSERT INTO purge_run
        (id,tenant_id,scope,product_id,product_key,device_ids,state,stage,next_action_at,
         request_time,created_at,started_at,stage_started_at)
        VALUES (?,?,?,NULLIF(?::uuid,?::uuid),?,?::uuid[],?,?,?,?,?,?,?)`,
		target.ID, target.TenantID, c.scopeName, target.ProductID, uuid.Nil, target.ProductKey,
		db.Array(target.DeviceIDs), state, r.Stage, next, target.RequestTime, now, started, started).Error
	if err != nil {
		return fmt.Errorf("purge: 建立运行记录: %w", err)
	}
	if err := c.receipts(ctx, r, ""); err != nil {
		return err
	}
	if r.Stage == 0 {
		return nil
	}
	return c.publish(ctx, r, now)
}

// 属主不订阅自己发布的提醒，本地参与方应在阶段提交后的第一次轮询就收到请求。
func (c *Coordinator) firstCheck(stage int, now time.Time) time.Time {
	if stage == c.stageOf(c.opts.Service) {
		return now
	}
	return now.Add(c.opts.Config.ResendMin)
}

// receipts 一次写入整轮名单。仅指定参与方重开时，其他参与方已完成的结果沿用到新首轮。
func (c *Coordinator) receipts(ctx context.Context, r runRow, reopen string) error {
	var ids []uuid.UUID
	var names []string
	var stages []int
	for i, group := range c.stages {
		if (i == 2) != (r.Stage == 3) {
			continue
		}
		for _, name := range group {
			names = append(names, name)
			ids = append(ids, c.opts.IDs.New())
			stages = append(stages, i+1)
		}
	}
	return c.opts.DB.Conn(ctx).Exec(`INSERT INTO purge_receipt
        (id,tenant_id,purge_id,round,participant,stage,state,items,reported_at,completed_at)
        SELECT v.id,?,?,?,v.name,v.stage,COALESCE(p.state,'pending'),COALESCE(p.items,'[]'::jsonb),
            p.reported_at,p.completed_at
        FROM unnest(?::uuid[],?::text[],?::smallint[]) v(id,name,stage)
        LEFT JOIN purge_receipt p ON ? <> '' AND v.name <> ? AND p.purge_id=? AND p.tenant_id=?
            AND p.round=? AND p.participant=v.name AND p.state='completed'`,
		r.TenantID, r.ID, r.Round, db.Array(ids), db.Array(names), db.Array(stages),
		reopen, reopen, r.ID, r.TenantID, r.Round-1).Error
}

func (c *Coordinator) publish(ctx context.Context, r runRow, now time.Time) error {
	body, err := anypb.New(&commonv1.PurgeRequestedPayload{PurgeId: r.ID.String(), Scope: c.scope, Attempt: r.Attempt})
	if err != nil {
		return err
	}
	source := c.opts.Service
	typ := source + "." + c.entity + ".purge_requested"
	id := c.opts.IDs.New()
	msg := &eventv1.DomainEvent{
		Id: id.String(), Type: typ, Source: source, TenantId: r.TenantID.String(),
		AggregateType: "purge", AggregateId: r.ID.String(), OccurTime: timestamppb.New(now), Payload: body,
		Actor: &eventv1.Actor{Type: commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE, Id: source},
	}
	return c.writer.Add(ctx, c.opts.DB.Conn(ctx), mq.Event{
		ID: id, Tenant: r.TenantID, Subject: mq.DomainSubject(source, c.entity, "purge_requested"),
		Type: "iot." + typ + ".v1", Time: now, Payload: msg,
	})
}
