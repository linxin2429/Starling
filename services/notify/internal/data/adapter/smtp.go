package adapter

import (
	"bufio"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/textproto"
	"strings"
	"time"

	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// smtpSession 仅运行在验证过原中继名的隐式 TLS 连接上。服务端回复总计最多 64 KiB。
type smtpSession struct {
	op     *attempt
	conn   net.Conn
	reader *textproto.Reader
}

func mailSession(op *attempt, conn net.Conn) biz.Observation {
	r := textproto.NewReader(bufio.NewReader(io.LimitReader(conn, 64<<10)))
	s := smtpSession{op: op, conn: conn, reader: r}
	if _, _, err := r.ReadResponse(220); err != nil {
		return s.classify(err)
	}
	greeting, err := s.command("EHLO notify.invalid", 250)
	if err != nil {
		return s.classify(err)
	}
	if op.Operation == biz.Probe {
		return success(biz.Connected, "SMTP_EHLO", "")
	}
	if !offersPlain(greeting) {
		return problem(biz.NotSent, "IDENTITY")
	}
	if err := s.submit(); err != nil {
		return s.classify(err)
	}
	// 已收到 DATA 终结后的 250，随后直接关闭连接。QUIT 失败不能抹去这条证据。
	return success(biz.Accepted, "RELAY_ACCEPTED", "")
}

func offersPlain(response string) bool {
	for line := range strings.SplitSeq(response, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 || !strings.EqualFold(fields[0], "AUTH") {
			continue
		}
		for _, mode := range fields[1:] {
			if strings.EqualFold(mode, "PLAIN") {
				return true
			}
		}
	}
	return false
}

func (s smtpSession) command(cmd string, want int) (string, error) {
	if err := s.op.check(); err != nil {
		return "", err
	}
	if _, err := io.WriteString(s.conn, cmd+"\r\n"); err != nil {
		return "", fmt.Errorf("notify: 中继命令写出: %w", err)
	}
	_, text, err := s.reader.ReadResponse(want)
	return text, err
}

func (s smtpSession) submit() error {
	e, c := s.op.Endpoint, s.op.Content
	auth := base64.StdEncoding.EncodeToString([]byte("\x00" + e.Username + "\x00" + e.Password))
	steps := []struct {
		cmd  string
		code int
	}{
		{"AUTH PLAIN " + auth, 235},
		{"MAIL FROM:<" + e.Sender + ">", 250},
		{"RCPT TO:<" + c.Destination + ">", 250},
		{"DATA", 354},
	}
	for _, step := range steps {
		if _, err := s.command(step.cmd, step.code); err != nil {
			return err
		}
	}
	wire := encodeMail(s.op.Material, s.op.clk.Now())
	if err := s.op.begin(); err != nil {
		return err
	}
	if _, err := io.WriteString(s.conn, wire); err != nil {
		return fmt.Errorf("notify: 中继正文写出: %w", err)
	}
	_, _, err := s.reader.ReadResponse(250)
	return err
}

func (s smtpSession) classify(err error) biz.Observation {
	proto, ok := errors.AsType[*textproto.Error](err)
	switch {
	case !ok:
		return s.op.failure(err)
	case proto.Code == 535 || proto.Code == 534:
		return problem(biz.Rejected, "IDENTITY")
	case proto.Code >= 400 && proto.Code <= 499:
		return problem(biz.Rejected, "TEMPORARY")
	case proto.Code >= 500 && proto.Code <= 599:
		return problem(biz.Rejected, "REQUEST")
	default:
		return s.op.failure(err)
	}
}

func encodeMail(m biz.Material, now time.Time) string {
	e, c := m.Endpoint, m.Content
	var b strings.Builder
	b.WriteString("From: <" + e.Sender + ">\r\nTo: <" + c.Destination + ">\r\n")
	b.WriteString("Subject: " + mime.BEncoding.Encode("UTF-8", c.Title) + "\r\n")
	b.WriteString("Date: " + now.UTC().Format(time.RFC1123Z) + "\r\n")
	b.WriteString("Message-ID: <" + m.AttemptID + "@" + m.Host + ">\r\n")
	b.WriteString("MIME-Version: 1.0\r\nContent-Type: text/plain; charset=UTF-8\r\n")
	b.WriteString("Content-Transfer-Encoding: base64\r\n\r\n")
	// Base64 字母表不含点，正文中不能出现 SMTP 终止序列。
	text := strings.ReplaceAll(strings.ReplaceAll(c.Text, "\r\n", "\n"), "\n", "\r\n")
	body := base64.StdEncoding.EncodeToString([]byte(text))
	for body != "" {
		n := min(76, len(body))
		b.WriteString(body[:n] + "\r\n")
		body = body[n:]
	}
	b.WriteString(".\r\n")
	return b.String()
}
