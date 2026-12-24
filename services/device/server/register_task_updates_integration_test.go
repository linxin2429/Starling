//go:build integration

package server

import (
	"context"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// taskUpdates 通过独立连接接收真实 core 推送，不使用 JetStream 重投。
type taskUpdates struct {
	nc  *nats.Conn
	sub *nats.Subscription
	rig *taskRig
}

func watchTasks(t *testing.T, r *taskRig) *taskUpdates {
	t.Helper()
	nc, err := nats.Connect(r.w.cfg.NATS.Servers[0])
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	sub, err := nc.SubscribeSync(mq.RealtimeSubject(r.tenant, "task"))
	require.NoError(t, err)
	require.NoError(t, nc.Flush())
	return &taskUpdates{nc: nc, sub: sub, rig: r}
}

type taskPoint struct {
	state    eventv1.TaskUpdate_State
	progress int32
}

func runningAt(progress int32) taskPoint {
	return taskPoint{eventv1.TaskUpdate_STATE_RUNNING, progress}
}

// expect 等待已提交步骤的推送，再用两端的 Flush 确保已发布的消息全部到达，断言没有多推或漏推。
func (u *taskUpdates) expect(t *testing.T, kind biz.TaskKind, id uuid.UUID, want ...taskPoint) {
	t.Helper()
	r := u.rig
	if len(want) > 0 {
		require.Eventually(t, func() bool {
			n, _, err := u.sub.Pending()
			return err == nil && n >= len(want)
		}, time.Second, 5*time.Millisecond)
	}
	require.NoError(t, r.w.mq.Flush(t.Context()))
	require.NoError(t, u.nc.Flush())
	n, _, err := u.sub.Pending()
	require.NoError(t, err)
	require.Equal(t, len(want), n)
	name := u.readTaskName(t, kind, id)
	var last time.Time
	for _, point := range want {
		msg, err := u.sub.NextMsg(time.Second)
		require.NoError(t, err)
		assert.Equal(t, mq.TaskUpdatedType(biz.ServiceName, string(kind)), msg.Header.Get(mq.HeaderType))
		assert.Equal(t, r.tenant.String(), msg.Header.Get(mq.HeaderTenant))
		var got eventv1.TaskUpdate
		require.NoError(t, proto.Unmarshal(msg.Data, &got))
		require.NoError(t, protovalidate.Validate(&got))
		assert.Equal(t, name, got.GetName())
		assert.Equal(t, r.tenant.String(), got.GetTenantId())
		assert.Equal(t, "user:"+r.user.ID, got.GetCreatedBy())
		assert.Equal(t, biz.ServiceName, got.GetService())
		assert.Equal(t, string(kind), got.GetKind())
		assert.Equal(t, point, taskPoint{got.GetState(), got.GetProgressPercent()})
		at := got.GetUpdateTime().AsTime()
		assert.False(t, at.Before(last))
		last = at
		if point.state == eventv1.TaskUpdate_STATE_FAILED {
			_, reason, _ := rowErr(t, r.row(t, id))
			assert.Equal(t, reason, got.GetErrorReason())
		} else {
			assert.Empty(t, got.GetErrorReason())
		}
	}
}

func (u *taskUpdates) readTaskName(t *testing.T, kind biz.TaskKind, id uuid.UUID) string {
	t.Helper()
	name := biz.TaskResourceName(kind, id)
	r := u.rig
	if kind == biz.TaskKindImport {
		task, err := r.tasks.importSvc.GetDeviceImportTask(r.ctx(t), &devicev1.GetDeviceImportTaskRequest{Name: name})
		require.NoError(t, err)
		return task.GetName()
	}
	task, err := r.tasks.exportSvc.GetDeviceExportTask(r.ctx(t), &devicev1.GetDeviceExportTaskRequest{Name: name})
	require.NoError(t, err)
	return task.GetName()
}

// TestTaskExportUpdates 通过导出执行者读取 1 台设备并上传一片，核对从开始到完成的状态序列。
func TestTaskExportUpdates(t *testing.T) {
	r := newTaskRig(t, defaultTaskOptions())
	u := watchTasks(t, r)
	r.seedExport(t, 1)
	task, err := r.tasks.uc.CreateExport(r.ctx(t), r.tenant, "")
	require.NoError(t, err)
	u.expect(t, biz.TaskKindExport, task.ID)
	stop := r.run(t, biz.TaskKindExport, nil)
	defer stop()
	tr := r.waitRow(t, task.ID, "导出结束", terminal)
	require.Equal(t, string(biz.TaskSucceeded), tr.State)
	u.expect(t, biz.TaskKindExport, task.ID, runningAt(0), runningAt(99),
		taskPoint{eventv1.TaskUpdate_STATE_SUCCEEDED, 100})
}

// TestTaskCleanupUpdate 验证未推进的任务由选主清理组件置为失败后，推送的错误原因与任务行一致。
func TestTaskCleanupUpdate(t *testing.T) {
	r := newTaskRig(t, defaultTaskOptions())
	u := watchTasks(t, r)
	id := r.startImport(t, importFile(validRows("stuck", 1)...))
	_, err := r.admin.Exec(t.Context(), `UPDATE device_task SET progress_time = now() - interval '2 hours'
WHERE tenant_id = $1 AND id = $2`, r.tenant, id)
	require.NoError(t, err)
	cleaner, ok := r.tasks.components[2].(*lro.Cleaner)
	require.True(t, ok)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- cleaner.Run(ctx) }()
	defer func() { cancel(); assert.NoError(t, <-done) }()
	tr := r.waitRow(t, id, "清理置失败", terminal)
	require.Equal(t, string(biz.TaskFailed), tr.State)
	_, reason, _ := rowErr(t, tr)
	assert.Equal(t, errorx.ReasonTimeout, reason)
	u.expect(t, biz.TaskKindImport, id, taskPoint{eventv1.TaskUpdate_STATE_FAILED, 0})
}

// TestTaskCancelWithoutNATS 按实际装配中断 NATS 连接。排队任务在数据库中仍能取消，失败只增加推送错误指标。
func TestTaskCancelWithoutNATS(t *testing.T) {
	r := newTaskRig(t, defaultTaskOptions())
	id := r.startImport(t, importFile(validRows("cut", 2)...))
	require.NoError(t, r.w.mq.Close(t.Context()))
	task, err := r.tasks.uc.CancelTask(r.ctx(t), biz.TaskKindImport, r.tenant, id)
	require.NoError(t, err)
	assert.Equal(t, biz.TaskCanceled, task.State)
	assert.Equal(t, string(biz.TaskCanceled), r.row(t, id).State)
	families, err := r.w.app.Metrics().Gather()
	require.NoError(t, err)
	var failed float64
	for _, family := range families {
		if family.GetName() == "iot_lro_push_errors_total" {
			for _, metric := range family.GetMetric() {
				failed += metric.GetCounter().GetValue()
			}
		}
	}
	assert.InDelta(t, 1, failed, 0)
}
