// Package notifycheck 离线核对 P3 N1 受控收件。只处理去标识化材料，不连接服务、厂商或终端。
package notifycheck

import "encoding/json/jsontext"

const (
	inbox      = "INBOX"
	webhook    = "WEBHOOK"
	smtp       = "SMTP"
	aliSMS     = "ALI_SMS"
	tencentSMS = "TENCENT_SMS"
	aliVoice   = "ALI_VOICE"
	dingTalk   = "DINGTALK"
	feishu     = "FEISHU"
	weCom      = "WECOM"
)

func matrix() [9]string {
	return [...]string{inbox, webhook, smtp, aliSMS, tencentSMS, aliVoice, dingTalk, feishu, weCom}
}

// 每类实体使用独立的、运行内稳定的非零小整数别名。映射表不进入核对工具。
type alias = uint16

type plan struct {
	Version      uint8      `json:"version"`
	Run          alias      `json:"run"`
	Commit       string     `json:"commit"`
	ConfigSHA256 string     `json:"config_sha256"`
	SealedMS     int64      `json:"sealed_ms"`
	Channels     []approval `json:"channels"`
}

type content struct {
	Target   alias  `json:"target"`
	Template alias  `json:"template"`
	Revision uint32 `json:"revision"`
	Language alias  `json:"language"`
}

type route struct {
	Account  alias   `json:"account"`
	Region   alias   `json:"region"`
	Revision uint32  `json:"revision"`
	Content  content `json:"content"`
}

type approval struct {
	Channel             string  `json:"channel"`
	Route               route   `json:"route"`
	Observer            alias   `json:"observer"`
	Approver            alias   `json:"approver"`
	Editor              alias   `json:"editor"`
	StartMS             int64   `json:"start_ms"`
	EndMS               int64   `json:"end_ms"`
	MaxCost             *uint32 `json:"max_cost"`
	MaxSends            uint16  `json:"max_sends"`
	Authorized          bool    `json:"authorized"`
	Consent             bool    `json:"consent"`
	Ownership           bool    `json:"ownership"`
	TemplateSigned      bool    `json:"template_signed"`
	SourceAllowed       bool    `json:"source_allowed"`
	TerminalReady       bool    `json:"terminal_ready"`
	IsolatedCredentials bool    `json:"isolated_credentials"`
	ControlledMembers   bool    `json:"controlled_members"`
	SingleTarget        bool    `json:"single_target"`
	NoMergeForwardRetry bool    `json:"no_merge_forward_retry"`
	RandomMarkers       bool    `json:"random_markers"`
	Marks               []mark  `json:"marks"`
}

type mark struct {
	SHA256    string `json:"marker_sha256"`
	Source    string `json:"source"`
	PlannedMS int64  `json:"planned_ms"`
}

type ledger struct {
	Version      uint8     `json:"version"`
	Run          alias     `json:"run"`
	PlanSHA256   string    `json:"plan_sha256"`
	Reviewer     alias     `json:"reviewer"`
	FromMS       int64     `json:"from_ms"`
	ThroughMS    int64     `json:"through_ms"`
	ClockErrorMS *uint8    `json:"clock_error_ms"`
	Continuous   bool      `json:"continuous"`
	Channels     []closure `json:"channels"`
	Attempts     []attempt `json:"attempts"`
}

type closure struct {
	Channel            string  `json:"channel"`
	Cost               *uint32 `json:"cost"`
	BillingMatched     bool    `json:"billing_matched"`
	CredentialsRevoked bool    `json:"credentials_revoked"`
	SafetyCleared      bool    `json:"safety_cleared"`
}

// 发送账本与独立收件分开。首次物理发送以外的每次尝试都须逐笔登记。
type attempt struct {
	Channel        string           `json:"channel"`
	SHA256         string           `json:"marker_sha256"`
	Source         string           `json:"source"`
	Route          route            `json:"route"`
	Intent         alias            `json:"intent"`
	Request        alias            `json:"request"`
	Dispatch       alias            `json:"dispatch"`
	Attempt        alias            `json:"attempt"`
	ProviderRef    alias            `json:"provider_ref"`
	OutID          alias            `json:"out_id"`
	CommittedMS    int64            `json:"committed_ms"`
	SentMS         int64            `json:"sent_ms"`
	AcceptedMS     int64            `json:"accepted_ms"`
	ProductionPath bool             `json:"production_path"`
	Recipients     uint16           `json:"recipients"`
	Evidence       string           `json:"evidence"`
	Webhook        *commit          `json:"webhook"`
	Reports        []providerReport `json:"reports"`
}

type commit struct {
	RequestSHA256     string `json:"request_sha256"`
	Receipt           alias  `json:"receipt"`
	CommittedMS       int64  `json:"committed_ms"`
	SignatureVerified bool   `json:"signature_verified"`
}

type providerReport struct {
	Attempt     alias          `json:"attempt"`
	ProviderRef alias          `json:"provider_ref"`
	Account     alias          `json:"account"`
	Target      alias          `json:"target"`
	MatchedMS   int64          `json:"matched_ms"`
	Proof       jsontext.Value `json:"proof"`
}

// 观察者独立登记实际目标、模板、语言和读到的完整标记。禁止以发送账本反填本表。
type terminal struct {
	Run         alias          `json:"run"`
	Channel     string         `json:"channel"`
	SHA256      string         `json:"marker_sha256"`
	Content     content        `json:"content"`
	Observer    alias          `json:"observer"`
	ObservedMS  int64          `json:"observed_ms"`
	Independent bool           `json:"independent"`
	Proof       jsontext.Value `json:"proof"`
}
