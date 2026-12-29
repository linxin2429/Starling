package service

import (
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// 校验失败必须来自输入，不能是 CEL 编译或运行错误。
func checkJobContract(t *testing.T, valid bool, msg proto.Message) {
	t.Helper()
	err := protovalidate.Validate(msg)
	if valid {
		require.NoError(t, err)
		return
	}
	var violation *protovalidate.ValidationError
	require.ErrorAs(t, err, &violation)
}

// TestCreateJobContract 覆盖 REST 采用的 JSON 字段名、六种选择器和六种操作。
func TestCreateJobContract(t *testing.T) {
	t.Parallel()
	const (
		id      = "0190f3f3-0000-7a00-8000-000000000001"
		product = `"product":"products/` + id + `",`
		names   = `"deviceNames":{"deviceNames":["sensor_01"]}`
		ids     = `"deviceIds":{"deviceIds":["` + id + `"]}`
		filter  = `"filter":"tags.region = \"cn\""`
		group   = `"group":"deviceGroups/` + id + `"`
		config  = `"configPush":{"config":"products/` + id + `/configs/` + id + `"}`
		body    = `"message":{"jobDocument":{"check":true}}`
		shadow  = `"shadowUpdate":{"desired":{"status":true}}`
		invoke  = `"serviceInvoke":{"serviceId":"light:on"}`
		upgrade = `"otaUpgrade":{"otaPackage":"otaPackages/` + id + `","purpose":"PURPOSE_VERIFY"}`
	)
	for _, tc := range []struct {
		name   string
		fields string
		valid  bool
	}{
		{"属性和产品", product + `"propertySet":{"properties":{"light":true}},"productScope":true`, true},
		{"服务和设备名", product + invoke + "," + names, true},
		{"作业文档和分组", body + "," + group, true},
		{"配置和 CSV", product + config + `,"targetUpload":"jobTargetUploads/` + id + `"`, true},
		{"写影子和持续检索", shadow + "," + filter + `,"selection":"SELECTION_CONTINUOUS"`, true},
		{"验证升级和设备 ID", product + upgrade + "," + ids + `,"rollout":{"maxInFlight":20}`, true},
		{"无操作", group, false},
		{"无目标", body, false},
		{"服务无产品", invoke + "," + group, false},
		{"设备名无产品", body + "," + names, false},
		{"产品目标未确认", product + shadow + `,"productScope":false`, false},
		{"配置产品不符", product + strings.Replace(config, id, idgen.NewString(), 1) + "," + group, false},
		{"持续任务不能指定列表", body + "," + ids + `,"selection":"SELECTION_CONTINUOUS"`, false},
		{"升级缺失在途上限", product + upgrade + "," + ids, false},
		{"验证升级不允许分组", product + upgrade + "," + group + `,"rollout":{"maxInFlight":1}`, false},
		{"显式未指定选择模式", body + "," + filter + `,"selection":"SELECTION_UNSPECIFIED"`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var job commandv1.Job
			require.NoError(t, protojson.Unmarshal([]byte(`{"displayName":"夜间维护",`+tc.fields+"}"), &job))
			checkJobContract(t, tc.valid, &commandv1.CreateJobRequest{Job: &job, ValidateOnly: true})
		})
	}

	// 列表省略操作和目标正文，仍须可读。相同内容不能用来创建任务。
	summary := &commandv1.Job{
		DisplayName: "夜间维护", Type: commandv1.Job_TYPE_MESSAGE, TargetKind: commandv1.Job_TARGET_KIND_FILTER,
	}
	checkJobContract(t, true, &commandv1.ListJobsResponse{Jobs: []*commandv1.Job{summary}})
	checkJobContract(t, false, &commandv1.CreateJobRequest{Job: summary})
}

func TestJobOperationsAndTargets(t *testing.T) {
	t.Parallel()
	for _, n := range []int{0, 1, 50, 51, 128, 129, 200, 201} {
		fields := make(map[string]*structpb.Value, n)
		for i := range n {
			fields["p"+strconv.Itoa(i)] = structpb.NewNumberValue(float64(i))
		}
		params := &structpb.Struct{Fields: fields}
		checkJobContract(t, n > 0 && n <= 200, &commandv1.JobPropertySet{Properties: params})
		checkJobContract(t, n <= 50, &commandv1.JobServiceInvoke{ServiceId: "start", Input: params})
		checkJobContract(t, n > 0 && n <= 128, &commandv1.JobShadowUpdate{Desired: params})
	}
	for _, n := range []int{0, 1, 1000, 1001} {
		ids := make([]string, n)
		names := make([]string, n)
		for i := range n {
			ids[i] = idgen.NewString()
			names[i] = fmt.Sprintf("sensor-%d", i)
		}
		checkJobContract(t, n > 0 && n <= 1000, &commandv1.JobDeviceIds{DeviceIds: ids})
		checkJobContract(t, n > 0 && n <= 1000, &commandv1.JobDeviceNames{DeviceNames: names})
	}
	const id = "0190f3f3-0000-7a00-8000-000000000001"
	checkJobContract(t, false, &commandv1.JobDeviceIds{DeviceIds: []string{id, id}})
	checkJobContract(t, false, &commandv1.JobDeviceIds{DeviceIds: []string{id, strings.ToUpper(id)}})
	checkJobContract(t, false, &commandv1.JobDeviceNames{DeviceNames: []string{"sensor", "sensor"}})
	for _, size := range []int64{0, 1, 32 << 20, 32<<20 + 1} {
		checkJobContract(t, size > 0 && size <= 32<<20, &commandv1.CreateJobTargetUploadRequest{
			JobTargetUpload: &commandv1.JobTargetUpload{SizeBytes: size},
		})
	}
}

func TestJobUpgradeContract(t *testing.T) {
	t.Parallel()
	upgrade := &commandv1.JobOtaUpgrade{OtaPackage: "otaPackages/" + idgen.NewString()}
	ids := &commandv1.JobDeviceIds{}
	job := &commandv1.Job{
		DisplayName: "升级", Product: "products/" + idgen.NewString(),
		Operation: &commandv1.Job_OtaUpgrade{OtaUpgrade: upgrade}, Target: &commandv1.Job_DeviceIds{DeviceIds: ids},
		Rollout: &commandv1.JobRollout{MaxInFlight: new(int32(20))},
	}
	for range 20 {
		ids.DeviceIds = append(ids.DeviceIds, idgen.NewString())
	}
	req := &commandv1.CreateJobRequest{Job: job}
	checkJobContract(t, true, req)
	upgrade.Purpose = commandv1.JobOtaUpgrade_PURPOSE_VERIFY.Enum()
	checkJobContract(t, true, req)
	ids.DeviceIds = append(ids.DeviceIds, idgen.NewString())
	checkJobContract(t, false, req)
	ids.DeviceIds = ids.DeviceIds[:20]
	job.Rollout.MaxInFlight = new(int32(21))
	checkJobContract(t, false, req)
	job.Rollout.MaxInFlight = new(int32(1))
	job.Schedule = &commandv1.JobSchedule{Window: &commandv1.JobWindow{
		StartMinute: new(int32(1380)), EndMinute: new(int32(0)), TimeZone: "Asia/Shanghai",
	}}
	checkJobContract(t, false, req)
	job.Schedule = nil
	job.Rollout.Stages = []*commandv1.JobStage{jobStage(1)}
	checkJobContract(t, false, req)
	upgrade.Purpose = commandv1.JobOtaUpgrade_PURPOSE_DEPLOY.Enum()
	checkJobContract(t, true, req)
	job.Selection = commandv1.Job_SELECTION_CONTINUOUS.Enum()
	job.Target = &commandv1.Job_ProductScope{ProductScope: true}
	checkJobContract(t, false, req)
	job.Rollout.Stages = nil
	checkJobContract(t, true, req)
	for _, h := range []time.Duration{0, 1, 167, 168} {
		upgrade.UrlTtl = durationpb.New(h * time.Hour)
		checkJobContract(t, h >= 1 && h <= 167, req)
	}
	upgrade.UrlTtl = nil
	for i := range 51 {
		upgrade.SourceVersions = append(upgrade.SourceVersions, "1.0."+strconv.Itoa(i))
		checkJobContract(t, i < 50, req)
	}
	upgrade.SourceVersions = []string{"invalid\nversion"}
	checkJobContract(t, false, req)
}

func jobStage(count int32) *commandv1.JobStage {
	return &commandv1.JobStage{Target: &commandv1.JobStage_Count{Count: count}, Advance: commandv1.JobStage_ADVANCE_AUTO}
}

func TestJobRolloutContract(t *testing.T) {
	t.Parallel()
	percent := func(n int32) *commandv1.JobStage {
		return &commandv1.JobStage{Target: &commandv1.JobStage_Percent{Percent: n}, Advance: commandv1.JobStage_ADVANCE_MANUAL}
	}
	for _, tc := range []struct {
		stages []*commandv1.JobStage
		valid  bool
	}{
		{nil, true},
		{[]*commandv1.JobStage{jobStage(5), jobStage(100)}, true},
		{[]*commandv1.JobStage{percent(1), percent(100)}, true},
		{[]*commandv1.JobStage{percent(0)}, false},
		{[]*commandv1.JobStage{percent(101)}, false},
		{[]*commandv1.JobStage{jobStage(2), jobStage(1)}, false},
		{[]*commandv1.JobStage{percent(2), percent(2)}, false},
		{[]*commandv1.JobStage{jobStage(5), percent(10)}, false},
		{[]*commandv1.JobStage{percent(5), jobStage(10)}, false},
	} {
		checkJobContract(t, tc.valid, &commandv1.JobRollout{Stages: tc.stages})
	}
	rollout := &commandv1.JobRollout{
		RatePerMinute: new(int32(10000)), MaxInFlight: new(int32(20000)), MaxInFlightPerGateway: new(int32(200)),
		ExecutionTimeout: durationpb.New(7 * 24 * time.Hour), MaxRetries: 5,
	}
	for i := range 10 {
		rollout.Stages = append(rollout.Stages, jobStage(int32(i+1)))
	}
	checkJobContract(t, true, rollout)
	rollout.Stages = append(rollout.Stages, jobStage(11))
	checkJobContract(t, false, rollout)
	rollout.Stages = rollout.Stages[:10]
	rollout.Stages[9] = jobStage(9)
	checkJobContract(t, false, rollout)
	for _, invalid := range []*commandv1.JobRollout{
		{RatePerMinute: new(int32(0))},
		{RatePerMinute: new(int32(10001))},
		{MaxInFlight: new(int32(20001))},
		{MaxInFlightPerGateway: new(int32(201))},
		{MaxRetries: 6},
		{ExecutionTimeout: durationpb.New(59 * time.Second)},
	} {
		checkJobContract(t, false, invalid)
	}
}

func TestJobScheduleAndPaging(t *testing.T) {
	t.Parallel()
	window := &commandv1.JobWindow{
		StartMinute: new(int32(1439)), EndMinute: new(int32(0)), DaysOfWeek: []int32{0, 6}, TimeZone: "UTC",
	}
	for _, d := range []time.Duration{29 * time.Minute, 30 * time.Minute, 365 * 24 * time.Hour, 366 * 24 * time.Hour} {
		checkJobContract(t, d >= 30*time.Minute && d <= 365*24*time.Hour, &commandv1.JobSchedule{
			StartTime: timestamppb.New(time.Unix(0, 0)), EndTime: timestamppb.New(time.Unix(0, 0).Add(d)), Window: window,
		})
	}
	window.StartMinute = new(int32(0))
	checkJobContract(t, false, window)
	window.StartMinute = new(int32(1))
	window.DaysOfWeek = []int32{0, 0}
	checkJobContract(t, false, window)
	for _, n := range []int32{-1, 0, 1, 100, 101, 500, 501} {
		checkJobContract(t, n >= 0 && n <= 100, &commandv1.ListJobsRequest{PageSize: n})
		checkJobContract(t, n >= 0 && n <= 500, &commandv1.ListJobExecutionsRequest{Parent: "jobs/" + idgen.NewString(), PageSize: n})
		checkJobContract(t, n > 0 && n <= 100, &commandv1.JobFailurePolicy{FailureThresholdPercent: &n})
	}
	checkJobContract(t, false, &commandv1.ListJobsRequest{Skip: 10001})
	checkJobContract(t, false, &commandv1.ListJobExecutionsRequest{Parent: "devices/" + idgen.NewString()})
}

func TestJobReportContract(t *testing.T) {
	t.Parallel()
	first := &commandv1.JobExecutionReport{
		JobId: idgen.NewString(), ExecutionId: idgen.NewString(), Attempt: 1,
		State: commandv1.JobExecution_STATE_IN_PROGRESS, Progress: 0,
		OccurTime: timestamppb.New(time.Unix(0, 0)),
	}
	req := &commandv1.ReportJobExecutionsRequest{TenantId: idgen.NewString()}
	checkJobContract(t, false, req)
	for range 100 {
		report := proto.CloneOf(first)
		report.ExecutionId = idgen.NewString()
		req.Reports = append(req.Reports, report)
	}
	checkJobContract(t, true, req)
	req.Reports = append(req.Reports, first)
	checkJobContract(t, false, req)
	req.Reports = []*commandv1.JobExecutionReport{first}
	for _, state := range []commandv1.JobExecution_State{
		commandv1.JobExecution_STATE_IN_PROGRESS, commandv1.JobExecution_STATE_SUCCEEDED,
		commandv1.JobExecution_STATE_FAILED, commandv1.JobExecution_STATE_CANCELED,
		commandv1.JobExecution_STATE_TIMED_OUT, commandv1.JobExecution_STATE_QUEUED,
		commandv1.JobExecution_STATE_REJECTED, commandv1.JobExecution_STATE_UNSPECIFIED,
	} {
		first.State = state
		first.Progress = 0
		if state == commandv1.JobExecution_STATE_SUCCEEDED {
			first.Progress = 100
		}
		checkJobContract(t, state == commandv1.JobExecution_STATE_IN_PROGRESS ||
			state == commandv1.JobExecution_STATE_SUCCEEDED || state == commandv1.JobExecution_STATE_FAILED, req)
	}
	first.State = commandv1.JobExecution_STATE_SUCCEEDED
	first.Progress = 99
	checkJobContract(t, false, req)
	first.State = commandv1.JobExecution_STATE_FAILED
	checkJobContract(t, false, req)
	first.Progress = 0
	for _, attempt := range []int32{0, 1, 6, 7} {
		first.Attempt = attempt
		checkJobContract(t, attempt >= 1 && attempt <= 6, req)
	}
	first.Attempt = 1
	first.StatusDetails = `{"d":"` + strings.Repeat("a", 4088) + `"}`
	checkJobContract(t, true, req)
	first.StatusDetails += " "
	checkJobContract(t, false, req)
	first.StatusDetails = ""
	first.State = commandv1.JobExecution_STATE_IN_PROGRESS
	for _, progress := range []int32{-1, 0, 42, 100, 101} {
		first.Progress = progress
		checkJobContract(t, progress >= 0 && progress <= 100, req)
	}
	first.Progress = 0
	first.OccurTime = nil
	checkJobContract(t, false, req)
}

func TestJobChangedContract(t *testing.T) {
	t.Parallel()
	e := &commandv1.JobChangedPayload{
		JobId: idgen.NewString(), Type: commandv1.Job_TYPE_OTA_UPGRADE, Purpose: commandv1.JobOtaUpgrade_PURPOSE_VERIFY,
		State: commandv1.Job_STATE_COMPLETED, Ref: "otaPackages/" + idgen.NewString(), ProductId: idgen.NewString(), Module: "default",
		Counts: &commandv1.JobStats{Total: 5, Succeeded: 5, AlreadyApplied: 1}, Revision: 2,
	}
	checkJobContract(t, true, e)
	e.Counts.AlreadyApplied = 6
	checkJobContract(t, false, e)
	e.Counts.AlreadyApplied = 1
	e.Counts.WaitingOnline = 1
	checkJobContract(t, false, e)
	e.Counts.WaitingOnline = 0
	e.Counts.Total = 6
	checkJobContract(t, false, e)
	e.Counts.Total = 5
	e.State = commandv1.Job_STATE_PAUSED
	checkJobContract(t, false, e)
	e.PauseReason = commandv1.Job_PAUSE_REASON_USER
	checkJobContract(t, true, e)
	e.Ref = "products/" + e.ProductId + "/configs/" + idgen.NewString()
	checkJobContract(t, false, e)
	e.Type = commandv1.Job_TYPE_CONFIG_PUSH
	e.Purpose = commandv1.JobOtaUpgrade_PURPOSE_DEPLOY
	e.Module = ""
	checkJobContract(t, true, e)
	e.ProductId = idgen.NewString()
	checkJobContract(t, false, e)
	e.Type = commandv1.Job_TYPE_PROPERTY_SET
	e.Ref = ""
	checkJobContract(t, true, e)
	e.ProductId = ""
	checkJobContract(t, false, e)
	e.Type = commandv1.Job_TYPE_MESSAGE
	checkJobContract(t, true, e)
	e.Module = "default"
	checkJobContract(t, false, e)

	task := &eventv1.TaskUpdate{
		TenantId: idgen.NewString(), Name: "jobs/" + e.JobId, Service: "command", Kind: "job",
		State: eventv1.TaskUpdate_STATE_PAUSED, CreatedBy: "user:" + idgen.NewString(), UpdateTime: timestamppb.New(time.Unix(0, 0)),
	}
	checkJobContract(t, true, task)
	task.Kind = "export"
	checkJobContract(t, false, task)
}
