package data

import (
	"bytes"
	"encoding/csv"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

func csvHeader(kind string) []string {
	if kind == biz.Stats {
		return []string{
			"key", "instance_count", "active_count", "hit_count", "acknowledged_count", "cleared_count",
			"automatic_count", "manual_count", "unacknowledged_count", "acknowledge_sum_ms",
			"clear_sum_ms", "mtta_ms", "mttr_ms",
		}
	}
	return []string{
		"record_id", "created_at", "alarm_id", "policy_id", "policy_revision", "product_id", "device_id",
		"action_id", "mid", "root_mid", "change", "reason", "actor", "hit_count", "revision", "notification_id",
	}
}

func number(v int64) string { return strconv.FormatInt(v, 10) }

func average(total, n int64) string {
	if n == 0 {
		return ""
	}
	return strconv.FormatFloat(float64(total)/float64(n), 'f', -1, 64)
}

func summaryFields(v biz.Summary) []string {
	return []string{
		v.Key, number(v.Instances), number(v.Active), number(v.Hits), number(v.Acknowledged),
		number(v.Cleared), number(v.Automatic), number(v.Manual),
		number(v.Instances - v.Acknowledged), number(v.AckSumMS),
		number(v.ClearSumMS), average(v.AckSumMS, v.Acknowledged), average(v.ClearSumMS, v.Cleared),
	}
}

func recordCSV(v biz.Record) []string {
	return []string{
		v.ID, v.CreatedAt.UTC().Format(time.RFC3339Nano), v.AlarmID, v.PolicyID, number(v.PolicyRevision),
		v.Object.ProductID, v.Object.DeviceID, v.ActionID, v.Cause.Mid, v.Cause.RootMid, v.Change, v.Reason, v.Actor,
		number(v.HitCount), number(v.Revision), v.NotificationID,
	}
}

// Excel 等软件可能跳过前导空格、BOM 与控制字符，再将内容识别为公式。
func safeCell(s string) string {
	trim := strings.TrimLeftFunc(s, func(r rune) bool {
		return unicode.IsSpace(r) ||
			unicode.IsControl(r) || r == '\ufeff'
	})
	if (trim != "" && strings.ContainsRune("=+-@", rune(trim[0]))) ||
		strings.ContainsAny(s[:len(s)-len(trim)], "\t\r\n") {
		return "'" + s
	}
	return s
}

func line(fields []string) ([]byte, error) {
	for i, v := range fields {
		fields[i] = safeCell(v)
	}
	var b bytes.Buffer
	w := csv.NewWriter(&b)
	if err := w.Write(fields); err != nil {
		return nil, fmt.Errorf("alarm: 编制 CSV: %w", err)
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return nil, fmt.Errorf("alarm: 写入 CSV: %w", err)
	}
	return b.Bytes(), nil
}
