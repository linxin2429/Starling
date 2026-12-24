package scriptproxy

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"time"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
)

// Calibrate 以相同的 busy 帧试跑 20 次，用单条执行时间的中位数换算每毫秒的循环次数。
// 调用方负责提供目标池的客户端，并以 product 身份签发服务令牌。
func Calibrate(ctx context.Context, client scriptv1.InternalServiceClient, tenantID, productID, src string,
	frame []byte, loops uint32,
) (int, error) {
	if client == nil || tenantID == "" || productID == "" || src == "" || len(frame) == 0 || loops == 0 {
		return 0, errors.New("scriptproxy: 校准参数不完整")
	}
	var samples [20]time.Duration
	for i := range samples {
		call, cancel := context.WithTimeout(ctx, 5*time.Second)
		r, err := client.RunDraftScript(call, &scriptv1.RunDraftScriptRequest{
			TenantId: tenantID, ProductId: productID, Source: src,
			ScriptFunction: scriptv1.RunDraftScriptRequest_FUNCTION_RAW_TO_PROTOCOL,
			Input:          &scriptv1.ScriptInput{Id: "calibration-" + strconv.Itoa(i), Data: frame},
		})
		cancel()
		if err != nil {
			return 0, fmt.Errorf("scriptproxy: 校准第 %d 次试跑: %w", i+1, err)
		}
		if r.GetOutput().GetStatus() != scriptv1.ScriptOutput_STATUS_OK || r.GetDuration().CheckValid() != nil ||
			r.GetDuration().AsDuration() <= 0 {
			return 0, fmt.Errorf("scriptproxy: 校准第 %d 次执行失败或时长无效（%s）", i+1, r.GetOutput().GetStatus())
		}
		samples[i] = r.GetDuration().AsDuration()
	}
	slices.Sort(samples[:])
	median := (float64(samples[9]) + float64(samples[10])) / 2
	rate := math.Round(float64(loops) * float64(time.Millisecond) / median)
	if rate < 1 || rate > math.MaxUint32 {
		return 0, errors.New("scriptproxy: 校准结果超出循环计数范围")
	}
	return int(rate), nil
}
