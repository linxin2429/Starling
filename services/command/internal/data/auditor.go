package data

import (
	"context"
	"strings"

	"gorm.io/gorm"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// 只记录标识符和字节数，绝不把报文、输入参数、脚本与输出送入审计。
func commandSummary(c *biz.Command) *commandv1.CommandAuditSummary {
	typ := commandv1.Command_Type_value["TYPE_"+strings.ToUpper(string(c.Type))]
	mode := commandv1.Command_Mode_value["MODE_"+strings.ToUpper(string(c.Mode))]
	state := commandv1.Command_State_value["STATE_"+strings.ToUpper(string(c.State))]
	return &commandv1.CommandAuditSummary{
		Command: c.Name(), Device: "devices/" + c.DeviceID.String(), Type: commandv1.Command_Type(typ),
		Mode: commandv1.Command_Mode(mode), State: commandv1.Command_State(state), Method: c.Method, Topic: c.Topic,
		PropertyIds: c.PropertyIDs, PayloadSize: count(int64(len(c.Payload))),
	}
}

func (e *Events) commandAudit(ctx context.Context, tx *gorm.DB, c, old *biz.Command) error {
	entry := audit.Entry{
		TenantID: c.TenantID.String(), Entity: "command", Action: "created",
		ResourceType: "command.iot/Command", ResourceName: c.Name(), New: commandSummary(c),
	}
	if old != nil {
		entry.Action = "canceled"
		entry.Old = commandSummary(old)
	}
	return e.recorder.Record(ctx, tx, entry)
}

func (e *Events) broadcastAudit(ctx context.Context, tx *gorm.DB, b *biz.Broadcast) error {
	entry := audit.Entry{
		TenantID: b.TenantID.String(), Entity: "broadcast", Action: "created",
		ResourceType: "command.iot/Broadcast", ResourceName: b.Name(),
		New: &commandv1.BroadcastAuditSummary{
			Broadcast: b.Name(), ProductKey: b.ProductKey, Topic: b.Topic, Qos: b.QoS,
			PayloadSize: count(b.PayloadSize), NodeCount: count(b.Nodes), RespondedNodeCount: count(b.Responded),
			RecipientCount: b.Recipients, ResultUnknown: b.FinishedAt.IsZero(),
		},
	}
	if b.FinishedAt.IsZero() {
		entry.Actor = new(audit.SystemActor("command"))
	}
	return e.recorder.Record(ctx, tx, entry)
}

func (e *Events) circuitAudit(ctx context.Context, tx *gorm.DB, c biz.Circuit) error {
	action, kind := "opened", commandv1.CommandScriptCircuit_ACTION_OPEN
	if c.Action == biz.CircuitReset {
		action, kind = "reset", commandv1.CommandScriptCircuit_ACTION_RESET
	}
	product := "products/" + c.ID.String()
	return e.recorder.Record(ctx, tx, audit.Entry{
		TenantID: c.TenantID.String(), Entity: "script_circuit", Action: action,
		ResourceType: "command.iot/CommandScriptCircuit", ResourceName: product + "/commandScriptCircuit",
		New: &commandv1.CommandScriptCircuitAuditSummary{Product: product, ScriptVersion: c.Version, Action: kind},
	})
}

// AuditTask 将跨租户运维操作的统计归入固定的平台租户。
func (r *Repository) AuditTask(ctx context.Context, task, instance, action string, totals biz.Work) error {
	platform, err := idgen.Parse(audit.PlatformTenantID)
	if err != nil {
		return err
	}
	return r.tenant(ctx, platform, func(ctx context.Context, tx *gorm.DB) error {
		return r.events.recorder.Record(ctx, tx, audit.Entry{
			TenantID: audit.PlatformTenantID, Entity: "platform_task", Action: action,
			ResourceType: "command.iot/PlatformTask", ResourceName: "platformTasks/" + task,
			Actor: new(audit.SystemActor("command")),
			New: &commandv1.PlatformTaskAuditSummary{
				Task: task, Instance: instance, ProcessedCount: totals.Processed, FailedCount: totals.Failed,
			},
		})
	})
}
