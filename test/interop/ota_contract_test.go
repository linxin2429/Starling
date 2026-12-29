package interop_test

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	otav1 "github.com/linxin2429/Starling/api/gen/go/iot/ota/v1"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/ota"
)

// TestOTAUpgradeContract 用同一次升级的契约样例核实 command、ota 和设备三方对报文的解释。
func TestOTAUpgradeContract(t *testing.T) {
	t.Parallel()
	var snapshot otav1.GetUpgradePackageResponse
	var prepare otav1.PrepareUpgradesRequest
	var prepared otav1.PrepareUpgradesResponse
	var report commandv1.ReportJobExecutionsRequest
	var accepted commandv1.ReportJobExecutionsResponse
	for name, message := range map[string]proto.Message{
		"ota/get_upgrade_package_response":       &snapshot,
		"ota/prepare_upgrades_request":           &prepare,
		"ota/prepare_upgrades_response":          &prepared,
		"command/report_job_executions_request":  &report,
		"command/report_job_executions_response": &accepted,
	} {
		b, err := os.ReadFile(filepath.Join("..", "..", "api", "testdata", "rpc", name+".textproto"))
		require.NoError(t, err)
		require.NoError(t, prototext.Unmarshal(b, message), name)
	}

	// 两个批次中的第一项是同一次执行。其余各项分别展示各自接口的其他判定。
	require.NotEmpty(t, prepare.GetItems())
	require.NotEmpty(t, prepared.GetResults())
	require.NotEmpty(t, report.GetReports())
	require.NotEmpty(t, accepted.GetResults())
	item, result := prepare.GetItems()[0], prepared.GetResults()[0]
	require.Equal(t, item.GetExecutionId(), result.GetExecutionId())
	require.Equal(t, otav1.UpgradeResult_OUTCOME_READY, result.GetOutcome())
	request, err := alink.ParseRequest(result.GetPayload())
	require.NoError(t, err)
	require.Equal(t, item.GetMessageId(), request.ID)
	require.Equal(t, "ota.device.upgrade", request.Method)
	params, err := ota.ParseParams(request.Params)
	require.NoError(t, err)
	require.Equal(t, prepare.GetJobId(), params.JobID)
	require.Equal(t, snapshot.GetModule(), params.Module)
	require.Equal(t, snapshot.GetVersion(), params.Version)
	require.Equal(t, snapshot.GetSizeBytes(), params.Size)
	require.Equal(t, ota.DownloadHTTPS, params.DownloadProtocol)
	sent, err := request.Timestamp.Millis()
	require.NoError(t, err)
	signed := time.UnixMilli(sent).Truncate(time.Hour)
	require.Equal(t, signed.Add(prepare.GetUrlTtl().AsDuration()+time.Hour).UnixMilli(), params.URLExpireAt)

	// 设备协议第 8.2 节的公开整包向量。设备按收到的字节计算摘要，并使用自身产品标识验签。
	firmware := []byte("starling firmware test vector\n")
	key, err := hex.DecodeString("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a")
	require.NoError(t, err)
	keys := map[string]ed25519.PublicKey{"ota202601": key}
	require.NoError(t, params.Verify(snapshot.GetProductKey(), int64(len(firmware)), sha256.Sum256(firmware), keys))

	done, ack := report.GetReports()[0], accepted.GetResults()[0]
	require.Equal(t, prepare.GetTenantId(), report.GetTenantId())
	require.Equal(t, params.JobID, done.GetJobId())
	require.Equal(t, item.GetExecutionId(), done.GetExecutionId())
	require.Equal(t, item.GetAttempt(), done.GetAttempt())
	require.Equal(t, commandv1.JobExecution_STATE_SUCCEEDED, done.GetState())
	require.Greater(t, done.GetOccurTime().AsTime().UnixMilli(), sent)
	require.True(t, done.GetOccurTime().AsTime().Before(item.GetDeadlineTime().AsTime()))
	var detail struct {
		Source string `json:"sourceVersion"`
		Target string `json:"targetVersion"`
	}
	require.NoError(t, json.Unmarshal([]byte(done.GetStatusDetails()), &detail))
	require.Contains(t, prepare.GetSourceVersions(), detail.Source)
	require.Equal(t, params.Version, detail.Target)
	require.Equal(t, done.GetExecutionId(), ack.GetExecutionId())
	require.Equal(t, commandv1.JobExecutionReportResult_OUTCOME_APPLIED, ack.GetOutcome())
}
