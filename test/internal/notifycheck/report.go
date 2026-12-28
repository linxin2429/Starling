package notifycheck

import (
	"encoding/json/v2"
	"fmt"
	"io"
	"slices"
)

const (
	pass    = "pass"
	pending = "unverified"
	invalid = "invalid"
	fail    = "fail"
)

// 已发现的安全违规或收件失败优先级最高，不能被无效采样或未验项抹去。
type decision struct {
	Result string   `json:"result"`
	Issues []string `json:"issues"`
}

func (d *decision) add(result, issue string) {
	order := []string{pass, pending, invalid, fail}
	if slices.Index(order, result) > slices.Index(order, d.Result) {
		d.Result = result
	}
	if issue != "" && !slices.Contains(d.Issues, issue) {
		d.Issues = append(d.Issues, issue)
	}
}

func (d *decision) include(other decision) {
	d.add(other.Result, "")
	for _, code := range other.Issues {
		d.add(other.Result, code)
	}
}

// Report 是只含脱敏别名、文件摘要和固定枚举的判定。仅完整九渠道均通过时返回零退出码。
type Report struct {
	decision
	Scenario           string    `json:"scenario"`
	Checker            string    `json:"checker"`
	Run                alias     `json:"run"`
	Commit             string    `json:"commit"`
	ConfigSHA256       string    `json:"config_sha256"`
	Reviewer           alias     `json:"reviewer"`
	PlanSHA256         string    `json:"plan_sha256"`
	LedgerSHA256       string    `json:"ledger_sha256"`
	TerminalSHA256     string    `json:"terminal_sha256"`
	SealedMS           int64     `json:"sealed_ms"`
	ClockErrorMS       *uint8    `json:"clock_error_ms"`
	FromMS             int64     `json:"from_ms"`
	ThroughMS          int64     `json:"through_ms"`
	RequiredThroughMS  int64     `json:"required_through_ms"`
	Expected           int       `json:"expected"`
	Matched            int       `json:"matched"`
	UnexpectedAttempts int       `json:"unexpected_attempts"`
	UnexpectedReceipts int       `json:"unexpected_receipts"`
	Channels           []summary `json:"channels"`
	Rows               []row     `json:"rows"`
}

type summary struct {
	decision
	Channel    string  `json:"channel"`
	Route      route   `json:"route"`
	Observer   alias   `json:"observer"`
	Approver   alias   `json:"approver"`
	Editor     alias   `json:"editor"`
	StartMS    int64   `json:"start_ms"`
	EndMS      int64   `json:"end_ms"`
	MaxSends   uint16  `json:"max_sends"`
	MaxCost    *uint32 `json:"max_cost"`
	Cost       *uint32 `json:"cost"`
	Expected   int     `json:"expected"`
	Planned    int     `json:"planned"`
	Attempts   int     `json:"attempts"`
	Receipts   int     `json:"receipts"`
	Duplicates int     `json:"duplicates"`
	Matched    int     `json:"matched"`
}

type row struct {
	decision
	Run            alias    `json:"run"`
	Channel        string   `json:"channel"`
	SHA256         string   `json:"marker_sha256"`
	Source         string   `json:"source"`
	Observer       alias    `json:"observer"`
	Reviewer       alias    `json:"reviewer"`
	Target         alias    `json:"target"`
	SentRoute      *route   `json:"sent_route"`
	Observed       *content `json:"observed"`
	ObservedBy     alias    `json:"observed_by"`
	Intent         alias    `json:"intent"`
	Request        alias    `json:"request"`
	Dispatch       alias    `json:"dispatch"`
	Attempt        alias    `json:"attempt"`
	ProviderRef    alias    `json:"provider_ref"`
	PlannedMS      int64    `json:"planned_ms"`
	CommittedMS    int64    `json:"committed_ms"`
	SentMS         int64    `json:"sent_ms"`
	AcceptedMS     int64    `json:"accepted_ms"`
	ObservedMS     int64    `json:"observed_ms"`
	MatchedMS      int64    `json:"matched_ms"`
	Evidence       string   `json:"evidence"`
	ProviderStatus string   `json:"provider_status"`
	Attempts       int      `json:"attempts"`
	Receipts       int      `json:"receipts"`
	Duplicates     int      `json:"duplicates"`
}

// ExitCode 把各类未通过原因区分开，未初始化的报告按无效处理。
func (r *Report) ExitCode() int {
	switch r.Result {
	case pass:
		return 0
	case fail:
		return 1
	case pending:
		return 2
	default:
		return 4
	}
}

// Write 输出完整评分 JSON 或逐标记的收件 JSONL。后者的单项结果不代表整轮合格。
func (r *Report) Write(out io.Writer, receipts bool) error {
	if !receipts {
		return writeLine(out, r)
	}
	for i := range r.Rows {
		if err := writeLine(out, &r.Rows[i]); err != nil {
			return err
		}
	}
	return nil
}

func writeLine(out io.Writer, data any) error {
	raw, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("编码核对结果: %w", err)
	}
	n, err := out.Write(append(raw, '\n'))
	if err != nil {
		return fmt.Errorf("写入核对结果: %w", err)
	}
	if n != len(raw)+1 {
		return io.ErrShortWrite
	}
	return nil
}
