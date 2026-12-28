package send

import (
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/egress"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

func TestHTTPSRequests(t *testing.T) {
	for _, test := range []struct {
		protocol, purpose, method, path string
	}{
		{biz.Webhook, biz.ProbeOnly, "HEAD", "/reports"},
		{biz.Webhook, biz.Send, "POST", "/reports"},
		{biz.Elastic, biz.Send, "POST", "/alerts/_bulk"},
		{biz.Elastic, biz.Query, "GET", "/alerts/_doc/"},
		{biz.Elastic, biz.ProbeOnly, "GET", "/alerts/_mapping"},
		{biz.ClickHouse, biz.Send, "POST", "/?async_insert=0&wait_end_of_query=1"},
		{biz.ClickHouse, biz.ProbeOnly, "POST", "/?wait_end_of_query=1"},
		{biz.Influx, biz.Send, "POST", "/api/v2/write?precision=ns"},
		{biz.Influx, biz.ProbeOnly, "GET", "/api/v2/buckets?org=sales&name=records"},
		{biz.TDengine, biz.Send, "POST", "/rest/sql/archive"},
		{biz.TDengine, biz.Query, "POST", "/rest/sql/archive"},
		{biz.TDengine, biz.ProbeOnly, "POST", "/rest/sql/archive"},
		{biz.S3, biz.Send, "PUT", "/records/cold/"},
		{biz.S3, biz.Query, "HEAD", "/records/cold/"},
		{biz.S3, biz.ProbeOnly, "HEAD", "/records/cold/probe"},
	} {
		t.Run(test.protocol+"/"+test.purpose, func(t *testing.T) {
			a := testAttempt(test.protocol, test.purpose)
			m := a.m
			op, err := operationFor(m)
			require.NoError(t, err)
			req, err := a.request(t.Context(), op)
			require.NoError(t, err)
			require.Equal(t, test.method, req.Method)
			require.True(t, strings.HasPrefix(req.URL.RequestURI(), test.path))
			require.Equal(t, "https", req.URL.Scheme)
			require.Equal(t, m.Config.Host, req.URL.Host)
			require.Nil(t, req.GetBody)
			require.Empty(t, req.Header.Get("Traceparent"))
			require.Empty(t, req.Header.Get("Cookie"))
			body, err := io.ReadAll(req.Body)
			require.NoError(t, err)
			require.NoError(t, req.Body.Close())
			require.Equal(t, string(op.body), string(body))
			if test.protocol == biz.S3 {
				require.Contains(t, req.Header.Get("Authorization"), "AWS4-HMAC-SHA256")
				if test.purpose == biz.Send {
					require.Equal(t, "*", req.Header.Get("If-None-Match"))
					require.Equal(t, m.Signature, req.Header.Get("X-Amz-Meta-Signature"))
				}
				return
			}
			require.NoError(t, egress.VerifySignature(req.Header.Get(egress.HeaderSignature),
				m.Credential.SigningKey, body, a.clock.Now(), 0))
			require.Equal(t, m.ActionID, req.Header.Get(egress.HeaderMessageID))
			require.NotEmpty(t, req.Header.Get("Authorization"))
		})
	}
}

func TestRequestFences(t *testing.T) {
	a := testAttempt(biz.Webhook, biz.Send)
	ctx := t.Context()
	_, err := a.request(ctx, operation{method: "POST", path: "@outside.invalid/"})
	require.ErrorIs(t, err, biz.ErrEndpoint)
	_, err = a.request(ctx, operation{method: "bad\nmethod", path: "/"})
	require.ErrorIs(t, err, biz.ErrEndpoint)
	op, err := operationFor(a.m)
	require.NoError(t, err)
	req, err := a.request(ctx, op)
	require.NoError(t, err)
	a.m.PermitUntil = a.clock.Now()
	_, err = io.ReadAll(req.Body)
	require.ErrorIs(t, err, egress.ErrNoPermit)
	require.NoError(t, req.Body.Close())
	a.m.Config.Protocol = "ftp"
	_, err = operationFor(a.m)
	require.ErrorIs(t, err, biz.ErrEndpoint)
	require.Equal(t, biz.Rejected, classify(a.m, 200, nil, nil, a.clock.Now()).Kind)
	a.m.Config.Protocol = biz.TDengine
	a.m.ActionID = "';DELETE"
	_, err = operationFor(a.m)
	require.ErrorIs(t, err, biz.ErrEndpoint)
}

func TestHTTPResponses(t *testing.T) {
	a := testAttempt(biz.Webhook, biz.Send)
	now := a.clock.Now()
	for _, test := range []struct {
		status int
		want   string
	}{
		{200, biz.Confirmed},
		{202, biz.Confirmed},
		{299, biz.Confirmed},
		{301, biz.PolicyBlocked},
		{307, biz.PolicyBlocked},
		{401, biz.PolicyBlocked},
		{403, biz.PolicyBlocked},
		{400, biz.Rejected},
		{404, biz.Rejected},
		{409, biz.Rejected},
		{422, biz.Rejected},
		{100, biz.Ambiguous},
		{408, biz.Ambiguous},
		{429, biz.Ambiguous},
		{500, biz.Ambiguous},
	} {
		result := classify(a.m, test.status, http.Header{"Retry-After": {"8"}}, nil, now)
		require.Equal(t, test.want, result.Kind)
		if test.status == 429 {
			require.Equal(t, 8*time.Second, result.RetryAfter)
			require.False(t, result.Fault)
		}
	}
	h := http.Header{"Content-Encoding": {"identity", "gzip"}}
	require.Equal(t, biz.Ambiguous, classify(a.m, 200, h, nil, now).Kind)
	h.Set("Content-Encoding", "gzip")
	require.Equal(t, biz.Ambiguous, classify(a.m, 200, h, nil, now).Kind)
	require.Equal(t, time.Minute, retryAfter(now.Add(time.Minute).Format(http.TimeFormat), now))
	require.Equal(t, time.Duration(0), retryAfter("-15", now))
	require.Equal(t, 24*time.Hour, retryAfter("100000", now))
}

func TestSinglePutAndReadback(t *testing.T) {
	m := testAttempt(biz.S3, biz.Send).m
	put := objectOp(m)
	require.Contains(t, put.path, "/2026/12/31/12/")
	require.True(t, strings.HasSuffix(put.path, "/"+compact(m.ActionID)+".json"))
	h := http.Header{}
	require.Equal(t, biz.Ambiguous, objectResult(m, 200, h).Kind)
	h.Set("X-Amz-Checksum-Sha256", "mismatch")
	require.Equal(t, biz.Conflict, objectResult(m, 200, h).Kind)
	h.Set("X-Amz-Checksum-Sha256", base64.StdEncoding.EncodeToString(m.Digest[:]))
	require.Equal(t, biz.Ambiguous, objectResult(m, 204, h).Kind)
	for _, status := range []int{409, 412} {
		require.Equal(t, biz.Ambiguous, classify(m, status, h, nil, m.EventTime).Kind)
	}
	require.Equal(t, biz.Confirmed, classify(m, 200, h, nil, m.EventTime).Kind)
	m.Purpose = biz.Query
	get := objectOp(m)
	require.Equal(t, put.path, get.path)
	require.Equal(t, biz.Absent, classify(m, 404, h, nil, m.EventTime).Kind)
	require.Equal(t, biz.Conflict, objectResult(m, 200, h).Kind)
	h.Set("Content-Length", strconv.Itoa(int(m.Size)))
	h.Set("X-Amz-Meta-Message-Id", m.ActionID)
	h.Set("X-Amz-Meta-Payload-Digest", digest(m))
	require.Equal(t, biz.Confirmed, objectResult(m, 200, h).Kind)
	for _, key := range []string{"X-Amz-Version-Id", "X-Amz-Meta-Message-Id", "X-Amz-Meta-Payload-Digest", "Content-Length"} {
		duplicate := h.Clone()
		duplicate.Set(key, "original")
		duplicate.Add(key, "other")
		require.Equal(t, biz.Ambiguous, objectResult(m, 200, duplicate).Kind)
	}
	h.Add("X-Amz-Checksum-Sha256", "other")
	require.Equal(t, biz.Ambiguous, objectResult(m, 200, h).Kind)
	m.Purpose = biz.ProbeOnly
	require.Equal(t, biz.Confirmed, objectResult(m, 200, h).Kind)
}

func TestElasticSingleCreate(t *testing.T) {
	a := testAttempt(biz.Elastic, biz.Send)
	m := a.m
	op, err := elasticOp(m)
	require.NoError(t, err)
	require.Len(t, strings.Split(string(op.body), "\n"), 3)
	require.Contains(t, string(op.body), `"create"`)
	require.NotContains(t, string(op.body), `"index"`)
	for _, test := range []struct {
		status int
		want   string
	}{
		{201, biz.Confirmed},
		{409, biz.Ambiguous},
		{429, biz.Retryable},
		{403, biz.PolicyBlocked},
		{404, biz.Rejected},
		{200, biz.Ambiguous},
		{503, biz.Ambiguous},
	} {
		body := fmt.Sprintf(`{"items":[{"create":{"_index":"alerts","_id":%q,"status":%d}}]}`,
			m.ActionID, test.status)
		o := classify(m, 200, http.Header{"Retry-After": {"123"}}, []byte(body), a.clock.Now())
		require.Equal(t, test.want, o.Kind)
		if test.status == 429 {
			require.Equal(t, 123*time.Second, o.RetryAfter)
		}
	}
	for _, raw := range []string{"{}", `{"items":[{"bad":{}}]}`, `{"items":[{"create":{"status":201}}]}`} {
		require.Equal(t, biz.Ambiguous, elasticResult(m, 200, []byte(raw)).Kind)
	}
	require.Equal(t, biz.Ambiguous, elasticResult(m, 204, nil).Kind)
	m.Purpose = biz.Query
	require.Equal(t, biz.Ambiguous, elasticResult(m, 200, []byte("{}")).Kind)
	read := fmt.Sprintf(`{
"found":true,"_index":"alerts","_id":%q,"_source":{"payload_digest":%q}
}`, m.ActionID, digest(m))
	require.Equal(t, biz.Confirmed, elasticResult(m, 200, []byte(read)).Kind)
	m.Purpose = biz.ProbeOnly
	require.Equal(t, biz.Rejected, elasticResult(m, 200, nil).Kind)
	const schema = `{"alerts":{"mappings":{"properties":{
        "target_id":{"type":"keyword"},"message_id":{"type":"keyword"},"payload_digest":{"type":"keyword"},
        "payload":{"type":"binary"},"signature":{"type":"keyword"},"event_time":{"type":"long"}
    }}}}`
	require.Equal(t, biz.Confirmed, elasticResult(m, 200, []byte(schema)).Kind)
}

func TestSeriesEvidence(t *testing.T) {
	a := testAttempt(biz.ClickHouse, biz.Send)
	m := a.m
	require.Equal(t, biz.Confirmed, classify(m, 200, nil, nil, a.clock.Now()).Kind)
	require.Equal(t, biz.Ambiguous, clickResult(m, 200, nil, []byte("Exception")).Kind)
	header := http.Header{}
	header.Set("X-ClickHouse-Exception-Code", "500")
	require.Equal(t, biz.Ambiguous, clickResult(m, 200, header, nil).Kind)
	m.Purpose = biz.ProbeOnly
	cols := make([]string, 0, 6)
	for _, field := range []string{"target_id", "message_id", "payload_digest", "payload", "signature"} {
		cols = append(cols, fmt.Sprintf(`{"name":%q,"type":"String"}`, field))
	}
	require.Equal(t, biz.Rejected, clickResult(m, 200, nil, []byte("{}")).Kind)
	require.Equal(t, biz.Rejected, clickResult(m, 200, nil, []byte(cols[0])).Kind)
	cols = append(cols, `{"name":"event_time","type":"Int64"}`)
	require.Equal(t, biz.Confirmed, clickResult(m, 200, nil, []byte(strings.Join(cols, "\n"))).Kind)
	m = testAttempt(biz.Influx, biz.Send).m
	line := influxOp(m)
	require.Contains(t, string(line.body), "temp,target="+compact(m.TargetID)+" message_id=")
	require.Equal(t, biz.Confirmed, classify(m, 204, nil, nil, m.EventTime).Kind)
	require.Equal(t, biz.Ambiguous, influxResult(m, 200, nil).Kind)
	m.Purpose = biz.ProbeOnly
	require.Equal(t, biz.Rejected, influxResult(m, 200, nil).Kind)
	require.Equal(t, biz.Confirmed, influxResult(m, 200, []byte(`{"buckets":[{"name":"records"}]}`)).Kind)
}

func TestTDEngine(t *testing.T) {
	a := testAttempt(biz.TDengine, biz.Send)
	m := a.m
	op, err := tdOp(m)
	require.NoError(t, err)
	require.Contains(t, string(op.body), compact(m.ActionID))
	require.NotContains(t, string(op.body), string(m.Payload))
	const inserted = `{"code":0,"column_meta":[["affected_rows","INT",4]],"data":[[1]]}`
	require.Equal(t, biz.Confirmed, classify(m, 200, nil, []byte(inserted), m.EventTime).Kind)
	for _, bad := range []string{`{"code":42}`, `{"code":0,"rows":1}`, `{"code":0,"data":[[1]]}`} {
		require.Equal(t, biz.Ambiguous, tdResult(m, 200, []byte(bad)).Kind)
	}
	m.Purpose = biz.Query
	require.Equal(t, biz.Ambiguous, tdResult(m, 200, []byte(`{"code":0}`)).Kind)
	read := fmt.Sprintf(`{"code":0,"data":[[%q]]}`, digest(m))
	require.Equal(t, biz.Confirmed, tdResult(m, 200, []byte(read)).Kind)
	require.Equal(t, biz.Absent, tdResult(m, 200, []byte(`{"code":0,"data":[]}`)).Kind)
	m.Purpose = biz.ProbeOnly
	const schema = `{"code":0,"data":[["ts","TIMESTAMP",8,""],["message_id","VARCHAR",32,"COMPOSITE KEY"],
        ["signature","VARCHAR",256,""],["payload","BINARY",45000,""],["payload_digest","VARCHAR",64,""]]}`
	require.Equal(t, biz.Confirmed, tdResult(m, 200, []byte(schema)).Kind)
	for _, bad := range []string{
		strings.Replace(schema, "COMPOSITE KEY", "NO COMPOSITE KEY", 1),
		strings.Replace(schema, "45000", "32768", 1),
		strings.Replace(schema, `["message_id"`, `["ts","TIMESTAMP",8,""],["message_id"`, 1),
	} {
		require.Equal(t, biz.Rejected, tdResult(m, 200, []byte(bad)).Kind)
	}
	missing := strings.Replace(schema, "COMPOSITE KEY", "", 1)
	require.Equal(t, biz.Rejected, tdResult(m, 200, []byte(missing)).Kind)
	require.Equal(t, biz.Rejected, tdResult(m, 200, []byte(`{"code":0,"data":[[]]}`)).Kind)
}
