package api_test

import (
	"os"
	"slices"
	"testing"

	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
)

// 任务、升级包和产品 ID 对应设备协议第 8.2 节及 ota 的 PrepareUpgrades 契约样例。
const (
	jobSampleID      = "0190f3f3-0000-7a00-8000-000000000001"
	jobSamplePackage = "otaPackages/0190f3f3-0000-7a00-8000-000000000002"
	jobSampleProduct = "0190f3f3-0000-7a00-8000-000000000003"
)

// jobEventSamples 记录同一次失败率暂停的领域事件和实时提示，两者均按历史二进制逐字段核对。
func jobEventSamples() map[string]eventSample {
	return map[string]eventSample{
		"iot.command.job.changed.v1": serviceSample("command.job.changed", "job", jobSampleID, 8,
			&commandv1.JobChangedPayload{
				JobId: jobSampleID, Type: commandv1.Job_TYPE_OTA_UPGRADE, Purpose: commandv1.JobOtaUpgrade_PURPOSE_DEPLOY,
				Ref: jobSamplePackage, ProductId: jobSampleProduct, Module: "default", State: commandv1.Job_STATE_PAUSED,
				PauseReason: commandv1.Job_PAUSE_REASON_FAILURE_RATE, Revision: 8,
				Counts: &commandv1.JobStats{
					Total: 100, Queued: 86, WaitingOnline: 20, InProgress: 3,
					Succeeded: 9, AlreadyApplied: 1, Failed: 2, Excluded: 3,
				},
			}),
		"iot.command.job.task_updated.v1": fixedSample(&eventv1.TaskUpdate{
			TenantId: sampleTenantID, Name: "jobs/" + jobSampleID, Service: "command", Kind: "job",
			State: eventv1.TaskUpdate_STATE_PAUSED, ProgressPercent: 11,
			CreatedBy: "user:" + sampleUserID, UpdateTime: timestamppb.New(sampleTime),
		}),
	}
}

// TestJobRoutes 固定 Jobs 入口、权限、审计与请求幂等键。
func TestJobRoutes(t *testing.T) {
	t.Parallel()
	methods := commandv1.File_iot_command_v1_job_service_proto.Services().ByName("JobService").Methods()
	principals := []commonv1.PrincipalType{
		commonv1.PrincipalType_PRINCIPAL_TYPE_USER, commonv1.PrincipalType_PRINCIPAL_TYPE_APP,
	}
	tests := []struct {
		name                   protoreflect.Name
		path, body, permission string
	}{
		{"CreateJob", "/api/v1/jobs", "job", "command:job:create"},
		{"GetJob", "/api/v1/{name=jobs/*}", "", "command:job:read"},
		{"ListJobs", "/api/v1/jobs", "", "command:job:read"},
		{"PauseJob", "/api/v1/{name=jobs/*}:pause", "*", "command:job:pause"},
		{"ResumeJob", "/api/v1/{name=jobs/*}:resume", "*", "command:job:resume"},
		{"CancelJob", "/api/v1/{name=jobs/*}:cancel", "*", "command:job:cancel"},
		{"ListJobExecutions", "/api/v1/{parent=jobs/*}/executions", "", "command:job:read"},
		{"CreateJobTargetUpload", "/api/v1/jobTargetUploads", "job_target_upload", "command:job:create"},
	}
	if methods.Len() != len(tests) {
		t.Fatalf("JobService 有 %d 个方法，期望 %d", methods.Len(), len(tests))
	}
	for _, tc := range tests {
		t.Run(string(tc.name), func(t *testing.T) {
			m := methods.ByName(tc.name)
			if m == nil {
				t.Fatalf("缺失方法 %s", tc.name)
			}
			write := tc.body != ""
			auth, ok := proto.GetExtension(m.Options(), commonv1.E_Auth).(*commonv1.AuthRule)
			if !ok || auth.GetAllowAnonymous() || auth.GetInternal() || auth.GetAudit() != write ||
				auth.GetPermission() != tc.permission || !slices.Equal(auth.GetPrincipalTypes(), principals) {
				t.Errorf("授权策略不符 %v", auth)
			}
			http, ok := proto.GetExtension(m.Options(), annotations.E_Http).(*annotations.HttpRule)
			if !ok || http.GetBody() != tc.body ||
				(write && http.GetPost() != tc.path) || (!write && http.GetGet() != tc.path) {
				t.Errorf("HTTP 映射不符 %v", http)
			}
			if write && m.Input().Fields().ByName("request_id") == nil {
				t.Error("写操作缺少 request_id")
			}
		})
	}
}

// TestJobInternalBoundary 固定内部回报的身份和上传凭据的敏感标注。
func TestJobInternalBoundary(t *testing.T) {
	t.Parallel()
	methods := commandv1.File_iot_command_v1_internal_service_proto.Services().ByName("InternalService").Methods()
	m := methods.ByName("ReportJobExecutions")
	if m == nil {
		t.Fatal("缺失升级回报方法")
	}
	auth, ok := proto.GetExtension(m.Options(), commonv1.E_Auth).(*commonv1.AuthRule)
	if !ok || auth.GetAllowAnonymous() || !auth.GetInternal() || auth.GetPermission() != "command:jobExecution:report" ||
		!slices.Equal(auth.GetPrincipalTypes(), []commonv1.PrincipalType{commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE}) {
		t.Error("升级回报只允许持有专用权限的服务身份")
	}
	if proto.HasExtension(m.Options(), annotations.E_Http) || m.Input().Fields().ByName("request_id") != nil {
		t.Error("内部升级回报不暴露 HTTP，按执行与尝试次数幂等")
	}
	url := (&commandv1.JobTargetUpload{}).ProtoReflect().Descriptor().Fields().ByName("upload_url")
	if url == nil || proto.GetExtension(url.Options(), commonv1.E_Sensitivity) != commonv1.Sensitivity_SENSITIVITY_SECRET {
		t.Error("CSV 上传地址必须按机密处理")
	}
}

// TestReportJobExecutionsSamples 核对双向样例的顺序、判定、尝试序号和结果，供 ota 与 command 独立联调。
func TestReportJobExecutionsSamples(t *testing.T) {
	t.Parallel()
	var req commandv1.ReportJobExecutionsRequest
	var resp commandv1.ReportJobExecutionsResponse
	for suffix, msg := range map[string]proto.Message{"request": &req, "response": &resp} {
		data, err := os.ReadFile("testdata/rpc/command/report_job_executions_" + suffix + ".textproto")
		if err != nil {
			t.Fatal(err)
		}
		if err := prototext.Unmarshal(data, msg); err != nil {
			t.Fatal(err)
		}
	}
	cases := []struct {
		attempt int32
		state   commandv1.JobExecution_State
		outcome commandv1.JobExecutionReportResult_Outcome
	}{
		{1, commandv1.JobExecution_STATE_SUCCEEDED, commandv1.JobExecutionReportResult_OUTCOME_APPLIED},
		{2, commandv1.JobExecution_STATE_FAILED, commandv1.JobExecutionReportResult_OUTCOME_CONFLICT},
		{1, commandv1.JobExecution_STATE_IN_PROGRESS, commandv1.JobExecutionReportResult_OUTCOME_NOT_FOUND},
	}
	if req.GetTenantId() != sampleTenantID || len(req.GetReports()) != len(cases) || len(resp.GetResults()) != len(cases) {
		t.Fatal("升级回报样例的租户或项数不符")
	}
	for i, tc := range cases {
		report, result := req.GetReports()[i], resp.GetResults()[i]
		if report.GetJobId() != jobSampleID || report.GetExecutionId() != result.GetExecutionId() ||
			report.GetAttempt() != tc.attempt || report.GetState() != tc.state || result.GetOutcome() != tc.outcome {
			t.Errorf("第 %d 项升级回报与结果不符", i)
		}
	}
}
