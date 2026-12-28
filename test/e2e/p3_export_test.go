//go:build e2e

package e2e

import (
	"bytes"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/test/internal/p3files"
	"github.com/linxin2429/Starling/test/internal/pushclient"
)

func (a p3Analysis) expectedRows() [][]string {
	ts := func(sec int) string { return strconv.FormatInt(a.at(sec).UnixMilli(), 10) }
	return [][]string{
		{"device", "ts", "state", "seq", "label"},
		{a.states, ts(10), "0", "9007199254740994", "'=SUM(1,2)"},
		{a.states, ts(20), "0", "9007199254740995", "' ＋1"},
		{a.states, ts(40), "1", "9007199254740996", `引号",逗号`},
	}
}

func (a p3Analysis) export(t *testing.T, tenant string) {
	t.Helper()
	updates := a.owner.pushClients(t, p3TaskSubscription())
	unrelated := a.scoped.pushClients(t, p3TaskSubscription())
	for _, format := range []datav1.DataExportTask_Format{datav1.DataExportTask_FORMAT_CSV, datav1.DataExportTask_FORMAT_XLSX} {
		task := a.dataExport(t, format)
		updates.p3TaskSucceeded(t, task.GetName())
		for _, denied := range []tenantAPI{a.scoped, a.outsider} {
			denied.p3Hidden(t, task.GetName(), "DATA_EXPORT_TASK_NOT_FOUND")
			r := denied.call(t, http.MethodPost, "/api/v1/"+task.GetName()+":generateDownloadUrl",
				&datav1.GenerateDataExportTaskDownloadUrlRequest{})
			require.Equal(t, http.StatusNotFound, r.status)
			require.Equal(t, "DATA_EXPORT_TASK_NOT_FOUND", r.body.Reason)
		}
		var link datav1.GenerateDataExportTaskDownloadUrlResponse
		a.owner.p3Post(t, task.GetName()+":generateDownloadUrl", &datav1.GenerateDataExportTaskDownloadUrlRequest{}, &link)
		raw := p3Download(t, link.GetDownloadUrl(), link.GetExpireTime(), tenant, 5*time.Minute)
		require.EqualValues(t, len(raw), task.GetResult().GetSizeBytes())
		switch format {
		case datav1.DataExportTask_FORMAT_CSV:
			require.True(t, bytes.HasPrefix(raw, []byte("\"device\",\"ts\",\"state\",\"seq\",\"label\"\r\n")))
			require.Equal(t, 4, bytes.Count(raw, []byte("\r\n")))
			require.Equal(t, a.expectedRows(), deviceCSV(t, raw))
		case datav1.DataExportTask_FORMAT_XLSX:
			rows, err := p3files.Rows(raw)
			require.NoError(t, err)
			require.Equal(t, a.expectedRows(), rows)
		case datav1.DataExportTask_FORMAT_UNSPECIFIED:
			t.Fatal("验收前必须明确导出格式")
		}
		finished := a.owner.call(t, http.MethodPost, "/api/v1/"+task.GetName()+":cancel", &datav1.CancelDataExportTaskRequest{})
		require.Equal(t, http.StatusBadRequest, finished.status)
		require.Equal(t, "DATA_EXPORT_TASK_FINISHED", finished.body.Reason)
	}
	var list datav1.ListDataExportTasksResponse
	a.owner.call(t, http.MethodGet, "/api/v1/dataExportTasks", nil).decode(t, &list)
	require.Len(t, list.GetDataExportTasks(), 2)
	a.scoped.call(t, http.MethodGet, "/api/v1/dataExportTasks", nil).decode(t, &list)
	require.Empty(t, list.GetDataExportTasks())
	unrelated.p3NoTasks(t)
	require.Zero(t, list.GetTotalSize())
}

func (a p3Analysis) dataExport(t *testing.T, format datav1.DataExportTask_Format) *datav1.DataExportTask {
	t.Helper()
	task := &datav1.DataExportTask{Format: format, Query: &datav1.DataExportQuery{
		Product: a.product, Devices: []string{a.states},
		StartTime: timestamppb.New(a.start), EndTime: timestamppb.New(a.at(60)),
		Selector: &datav1.DataExportQuery_Raw{Raw: &datav1.RawExport{PropertyIds: []string{"state", "seq", "label"}}},
	}}
	var created, again datav1.DataExportTask
	path := "dataExportTasks?requestId=" + uuid.NewV4().String()
	a.owner.p3Post(t, path, task, &created)
	a.owner.p3Post(t, path, task, &again)
	require.NotEmpty(t, created.GetName())
	require.Equal(t, created.GetName(), again.GetName())
	require.Nil(t, created.GetQuery())
	a.owner.p3Await(t, created.GetName(), &created, func() bool {
		return created.GetState() >= datav1.DataExportTask_STATE_SUCCEEDED
	})
	require.Equal(t, datav1.DataExportTask_STATE_SUCCEEDED, created.GetState(), created.GetError().GetMessage())
	require.EqualValues(t, 100, created.GetProgressPercent())
	require.Equal(t, format, created.GetFormat())
	require.EqualValues(t, len(a.expectedRows())-1, created.GetResult().GetRowCount())
	require.NotNil(t, created.GetResult().GetExpireTime())
	require.Equal(t, "user:"+a.owner.p3User(t), created.GetCreator())
	return &created
}

func p3Download(t *testing.T, signed string, expires *timestamppb.Timestamp, tenant string, lifetime time.Duration) []byte {
	t.Helper()
	location, err := url.Parse(signed)
	require.True(t, err == nil, "预签名地址无效")
	require.True(t, strings.HasPrefix(location.Path, "/iot-exports/"+tenant+"/"), "导出对象必须位于来源租户的前缀下")
	valid := expires.AsTime().Sub(clock.Real().Now())
	require.Positive(t, valid)
	require.LessOrEqual(t, valid, lifetime)
	return taskObject(t, requireEnv(t, "S3_ENDPOINT")["S3_ENDPOINT"], signed, nil, nil)
}

func p3TaskSubscription() *pushv1.Subscription {
	return &pushv1.Subscription{SubscriptionId: "p3-tasks", Types: []pushv1.UpdateType{pushv1.UpdateType_UPDATE_TYPE_TASK}}
}

func (p pushPair) p3TaskSucceeded(t *testing.T, name string) {
	t.Helper()
	p.expect(t, sdkWait, func(frame *pushv1.ServerFrame) bool {
		update := frame.GetTask()
		if update.GetTask() != name || update.GetState() < eventv1.TaskUpdate_STATE_SUCCEEDED {
			return false
		}
		require.Equal(t, eventv1.TaskUpdate_STATE_SUCCEEDED, update.GetState())
		require.EqualValues(t, 100, update.GetProgressPercent())
		return true
	})
}

// 在两种推送通道均已见到发起人的终态，且同租户非发起者已被查询接口拒绝后，再核对完整接收区间。
func (p pushPair) p3NoTasks(t *testing.T) {
	t.Helper()
	for _, link := range p {
		for range len(link.inbox) {
			entry := <-link.inbox
			require.NoError(t, entry.err)
			require.NoError(t, pushclient.FrameError(entry.frame))
			require.Nil(t, entry.frame.GetDataLoss())
			require.Nil(t, entry.frame.GetTask(), "任务只能推送给发起人")
		}
	}
}
