package notifycheck

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"io"
	"os"
	"strings"
	"time"
)

const maxFile = 1 << 20

func digest(body []byte) string {
	h := sha256.Sum256(body)
	return hex.EncodeToString(h[:])
}

func validHex(s string, length int) bool {
	if len(s) != length || s == strings.Repeat("0", length) {
		return false
	}
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func strict(data []byte, target any) bool {
	return len(data) > 0 && data[0] == '{' &&
		json.Unmarshal(data, target, json.RejectUnknownMembers(true)) == nil
}

func terminals(data []byte) ([]terminal, bool) {
	rows := make([]terminal, 0, 27)
	for line := range bytes.Lines(data) {
		var item terminal
		if len(rows) >= 512 || !strict(bytes.TrimSpace(line), &item) {
			return nil, false
		}
		rows = append(rows, item)
	}
	return rows, true
}

// 只打开受控目录的固定文件，拒绝链接、设备、管道和宽松权限。错误不回显路径或输入。
func readFile(root *os.Root, name string, sealed bool) ([]byte, bool) {
	info, err := root.Lstat(name)
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxFile {
		return nil, false
	}
	if perm := info.Mode().Perm(); perm != 0o400 && (sealed || perm != 0o600) {
		return nil, false
	}
	f, err := root.Open(name)
	if err != nil {
		return nil, false
	}
	opened, statErr := f.Stat()
	body, readErr := io.ReadAll(io.LimitReader(f, maxFile+1))
	closeErr := f.Close()
	if statErr != nil || readErr != nil || closeErr != nil || !os.SameFile(info, opened) ||
		opened.Mode() != info.Mode() || int64(len(body)) != info.Size() {
		return nil, false
	}
	return body, true
}

// Check 在目录中核验清单、发送账本和独立终端记录。清单摘要必须从演练前的独立留档取得。
func Check(dir, pinnedSHA256 string, now time.Time) Report {
	report := newReport()
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode().Perm() != 0o700 {
		report.add(invalid, "private_directory")
		return report
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		report.add(invalid, "open_directory")
		return report
	}
	a, okPlan := readFile(root, "n1-plan.json", true)
	b, okLedger := readFile(root, "n1-ledger.json", false)
	c, okTerminal := readFile(root, "n1-terminal.jsonl", false)
	if err := root.Close(); err != nil || !okPlan || !okLedger || !okTerminal {
		report.add(invalid, "private_inputs")
		return report
	}
	report.PlanSHA256, report.LedgerSHA256, report.TerminalSHA256 = digest(a), digest(b), digest(c)
	if pinnedSHA256 != report.PlanSHA256 {
		report.add(invalid, "unsealed_plan")
		return report
	}
	report.parse(a, b, c, now)
	return report
}

func (report *Report) parse(a, b, c []byte, now time.Time) {
	var p plan
	var l ledger
	rows, ok := terminals(c)
	if !ok || !strict(bytes.TrimSpace(a), &p) || !strict(bytes.TrimSpace(b), &l) ||
		len(p.Channels) > 9 || len(l.Channels) > 9 || len(l.Attempts) > 512 {
		report.add(invalid, "input_format")
		return
	}
	if l.PlanSHA256 != report.PlanSHA256 || l.Run != p.Run || p.Version != 1 || l.Version != 1 {
		report.add(invalid, "run_mismatch")
		return
	}
	evaluate(report, &p, &l, rows, now.UnixMilli())
}

func newReport() Report {
	return Report{
		Scenario: "N1", Checker: "notifycheck/v1", Expected: 27,
		decision: decision{Result: pass},
	}
}
