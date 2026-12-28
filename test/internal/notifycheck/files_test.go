package notifycheck

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCompleteOfflineMatrix(t *testing.T) {
	f := sample()
	slices.Reverse(f.t)
	slices.Reverse(f.l.Attempts)
	slices.Reverse(f.p.Channels)
	dir, pin := f.inputs(t)
	report := Check(dir, pin, f.now)
	require.Equal(t, pass, report.Result, report.Issues)
	require.Zero(t, report.ExitCode())
	require.Equal(t, 27, report.Expected)
	require.Equal(t, 27, report.Matched)
	require.Equal(t, f.l.ThroughMS, report.RequiredThroughMS)
	require.Equal(t, pin, report.PlanSHA256)
	require.Len(t, report.Channels, 9)
	for i := range report.Channels {
		s := &report.Channels[i]
		require.Equal(t, matrix()[i], s.Channel)
		require.Equal(t, 3, s.Matched)
		require.Equal(t, 3, s.Receipts)
		require.Equal(t, 3, s.Attempts)
		require.Zero(t, s.Duplicates)
	}
	var full, receipts bytes.Buffer
	require.NoError(t, report.Write(&full, false))
	require.NoError(t, report.Write(&receipts, true))
	require.Contains(t, full.String(), `"result":"pass"`)
	require.Contains(t, full.String(), `"checker":"notifycheck/v1"`)
	require.NotContains(t, full.String(), `"proof"`)
	require.Equal(t, "ACCEPTED/RELAY_ACCEPTED", report.Rows[smtpAt].Evidence)
	require.Equal(t, "ACCEPTED/BOT_ACCEPTED", report.Rows[weComAt].Evidence)
	require.Equal(t, "DELIVERED/VOICE_PLAYED", report.Rows[voiceAt].ProviderStatus)
	require.Equal(t, "DELIVERED/SMS_REPORT", report.Rows[tencentAt].ProviderStatus)
	require.Equal(t, "DELIVERED/SMS_REPORT", report.Rows[aliSMSAt].ProviderStatus)
	require.Empty(t, report.Rows[feishuAt].ProviderStatus)
	count := 0
	for line := range bytes.Lines(receipts.Bytes()) {
		var r row
		require.NoError(t, json.Unmarshal(line, &r))
		require.Equal(t, pass, r.Result)
		require.Equal(t, 1, r.Attempts)
		require.Equal(t, 1, r.Receipts)
		require.Equal(t, r.SHA256, report.Rows[count].SHA256)
		count++
	}
	require.Equal(t, 27, count)
	require.Equal(t, report, Check(dir, pin, f.now))
}

type brokenWriter struct{}

func (brokenWriter) Write([]byte) (int, error) {
	return 0, errors.New("中断")
}

type partialWriter struct{}

func (partialWriter) Write(b []byte) (int, error) {
	return len(b) - 1, nil
}

func TestWriteErrors(t *testing.T) {
	report := sample().score()
	require.Error(t, report.Write(brokenWriter{}, false))
	require.Error(t, report.Write(brokenWriter{}, true))
	require.ErrorIs(t, report.Write(partialWriter{}, false), io.ErrShortWrite)
	require.Equal(t, 4, (&Report{}).ExitCode())
}

func TestInputProtection(t *testing.T) {
	cases := []struct {
		name, issue string
		change      func(t *testing.T, dir, pin string) string
	}{
		{"wrong seal", "unsealed_plan", func(_ *testing.T, _, _ string) string { return "different" }},
		{"directory", "private_directory", func(t *testing.T, dir, pin string) string {
			require.NoError(t, os.Chmod(dir, 0o750))
			return pin
		}},
		{"writable plan", "private_inputs", func(t *testing.T, dir, pin string) string {
			require.NoError(t, os.Chmod(filepath.Join(dir, "n1-plan.json"), 0o600))
			return pin
		}},
		{"symbolic link", "private_inputs", func(t *testing.T, dir, pin string) string {
			path := filepath.Join(dir, "n1-ledger.json")
			require.NoError(t, os.Rename(path, path+".old"))
			require.NoError(t, os.Symlink(path+".old", path))
			return pin
		}},
		{"oversized", "private_inputs", func(t *testing.T, dir, pin string) string {
			require.NoError(t, os.Truncate(filepath.Join(dir, "n1-ledger.json"), maxFile+1))
			return pin
		}},
		{"wrong run", "run_mismatch", func(t *testing.T, dir, pin string) string {
			l := ledger{Version: 1, Run: 12, PlanSHA256: pin}
			require.NoError(t, os.WriteFile(filepath.Join(dir, "n1-ledger.json"), encoded(t, l), 0o600))
			return pin
		}},
		{"unexpected field", "input_format", func(t *testing.T, dir, pin string) string {
			body := []byte(`{"address":"do-not-echo"}`)
			require.NoError(t, os.WriteFile(filepath.Join(dir, "n1-terminal.jsonl"), body, 0o600))
			return pin
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := sample()
			dir, pin := f.inputs(t)
			report := Check(dir, tc.change(t, dir, pin), f.now)
			require.Equal(t, invalid, report.Result)
			require.Equal(t, 4, report.ExitCode())
			require.Contains(t, report.Issues, tc.issue)
			require.NotContains(t, string(encoded(t, report)), "do-not-echo")
		})
	}
}

func TestStrictJSONLines(t *testing.T) {
	for _, input := range []string{
		`null`, `[]`, `{}{}`, `{"run":1,"run":2}`, `{"Run":1}`, `{"run":90000}`,
		"{}\n\n", strings.Repeat("{}\n", 513), "{\"channel\":\"\xff\"}",
	} {
		_, ok := terminals([]byte(input))
		require.False(t, ok)
	}
}

func FuzzTerminalRows(f *testing.F) {
	f.Add([]byte(`{"run":1}`))
	f.Add([]byte(`{"proof":{"nested":[]}}`))
	f.Add([]byte("null\n"))
	f.Fuzz(func(t *testing.T, b []byte) {
		if len(b) > maxFile {
			t.Skip()
		}
		rows, ok := terminals(b)
		if ok {
			require.LessOrEqual(t, len(rows), 512)
			for i := range rows {
				terminalProof(rows[i].Channel, &attempt{}, &rows[i])
			}
		}
	})
}
