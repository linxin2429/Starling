package send

import (
	"bytes"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"net/http"
	"net/url"
	"strconv"

	"github.com/linxin2429/Starling/pkg/idgen"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

func encode(b []byte) string { return base64.StdEncoding.EncodeToString(b) }

func clickOp(m *biz.Material) (operation, error) {
	table := m.Config.Database + "." + m.Config.Table
	if m.Purpose == biz.ProbeOnly {
		return operation{
			http.MethodPost, "/?wait_end_of_query=1", "text/plain",
			[]byte("DESCRIBE TABLE " + table + " FORMAT JSONEachRow"),
		}, nil
	}
	data, err := row(m)
	if err != nil {
		return operation{}, err
	}
	statement := "INSERT INTO " + table +
		" (target_id,message_id,payload_digest,payload,signature,event_time) FORMAT JSONEachRow"
	path := "/?async_insert=0&wait_end_of_query=1&query_id=" + m.ActionID + "&query=" + url.QueryEscape(statement)
	return operation{http.MethodPost, path, "application/x-ndjson", append(data, '\n')}, nil
}

func clickResult(m *biz.Material, code int, h http.Header, b []byte) biz.Outcome {
	if code != 200 || h.Get("X-ClickHouse-Exception-Code") != "" {
		return outcome(biz.Ambiguous, "COLUMN_STORE_EXCEPTION")
	}
	if m.Purpose != biz.ProbeOnly {
		if len(bytes.TrimSpace(b)) != 0 {
			return outcome(biz.Ambiguous, "COLUMN_STORE_RESPONSE")
		}
		return biz.Result(biz.Confirmed, "ROWS_INSERTED", []byte(m.ActionID))
	}
	expected := map[string]string{
		"target_id": "String", "message_id": "String", "payload_digest": "String",
		"payload": "String", "signature": "String", "event_time": "Int64",
	}
	for line := range bytes.SplitSeq(bytes.TrimSpace(b), []byte{'\n'}) {
		var col struct {
			Name string `json:"name"`
			Type string `json:"type"`
		}
		if json.Unmarshal(line, &col) != nil || col.Type == "" || col.Type != expected[col.Name] {
			return outcome(biz.Rejected, "SCHEMA_MISMATCH")
		}
		delete(expected, col.Name)
	}
	if len(expected) > 0 {
		return outcome(biz.Rejected, "SCHEMA_MISMATCH")
	}
	return outcome(biz.Confirmed, "SCHEMA_VERIFIED")
}

func influxOp(m *biz.Material) operation {
	d := &m.Config
	if m.Purpose == biz.ProbeOnly {
		return operation{method: http.MethodGet, path: "/api/v2/buckets?org=" + url.QueryEscape(d.Org) +
			"&name=" + url.QueryEscape(d.Bucket) + "&limit=1"}
	}
	path := "/api/v2/write?precision=ns&org=" + url.QueryEscape(d.Org) + "&bucket=" + url.QueryEscape(d.Bucket)
	// 只有受限标识符、规范 UUID 和 Base64 数据进入行协议。mid 不进入 tag。
	line := d.Measurement + ",target=" + compact(m.TargetID) + " message_id=" + strconv.Quote(m.ActionID) +
		",event_time=" + strconv.FormatInt(m.EventTime.UnixMilli(), 10) +
		"i,payload_digest=" + strconv.Quote(digest(m)) +
		",payload=" + strconv.Quote(encode(m.Payload)) + ",signature=" + strconv.Quote(m.Signature) +
		" " + strconv.FormatInt(m.WriteTime.UnixNano(), 10) + "\n"
	return operation{http.MethodPost, path, "text/plain; charset=utf-8", []byte(line)}
}

func influxResult(m *biz.Material, code int, b []byte) biz.Outcome {
	if m.Purpose != biz.ProbeOnly {
		if code != 204 || len(b) != 0 {
			return outcome(biz.Ambiguous, "POINT_NOT_CONFIRMED")
		}
		return biz.Result(biz.Confirmed, "POINT_WRITTEN", []byte(m.ActionID))
	}
	var data struct {
		Buckets []struct {
			Name string `json:"name"`
		} `json:"buckets"`
	}
	if code != 200 || json.Unmarshal(b, &data) != nil || len(data.Buckets) != 1 ||
		data.Buckets[0].Name != m.Config.Bucket {
		return outcome(biz.Rejected, "BUCKET_NOT_VISIBLE")
	}
	return outcome(biz.Confirmed, "BUCKET_VISIBLE")
}

func tdOp(m *biz.Material) (operation, error) {
	d := &m.Config
	stmt := "DESCRIBE " + d.Table
	if m.Purpose != biz.ProbeOnly {
		mid, err := idgen.Parse(m.ActionID)
		if err != nil || m.EventTime.Year() < 1970 || m.EventTime.Year() > 2261 {
			return operation{}, biz.ErrEndpoint
		}
		id := idgen.Compact(mid)
		ts := strconv.FormatInt(m.EventTime.UnixMilli(), 10)
		if m.Purpose == biz.Query {
			stmt = "SELECT payload_digest FROM " + d.Table + " WHERE ts=" + ts + " AND message_id='" + id + "' LIMIT 2"
		} else {
			stmt = "INSERT INTO " + d.Table + " (ts,message_id,payload_digest,payload,signature) VALUES (" +
				ts + ",'" + id + "','" + digest(m) + "','" + encode(m.Payload) + "','" +
				encode([]byte(m.Signature)) + "')"
		}
	}
	return operation{http.MethodPost, "/rest/sql/" + d.Database, "text/plain; charset=utf-8", []byte(stmt)}, nil
}

type tdResponse struct {
	Code *int               `json:"code"`
	Meta [][]jsontext.Value `json:"column_meta"`
	Data [][]jsontext.Value `json:"data"`
}

func tdResult(m *biz.Material, code int, b []byte) biz.Outcome {
	var v tdResponse
	if code != 200 || json.Unmarshal(b, &v) != nil || v.Code == nil || *v.Code != 0 {
		return outcome(biz.Ambiguous, "TSDB_UNCONFIRMED")
	}
	switch m.Purpose {
	case biz.ProbeOnly:
		return tdSchema(v.Data)
	case biz.Query:
		if v.Data != nil && len(v.Data) == 0 {
			return outcome(biz.Absent, "POINT_MISSING")
		}
		var hash string
		if len(v.Data) == 1 && len(v.Data[0]) == 1 && json.Unmarshal(v.Data[0][0], &hash) == nil {
			return compare(m, hash)
		}
	case biz.Send:
		return tdInsert(&v, b)
	}
	return outcome(biz.Ambiguous, "TSDB_UNCONFIRMED")
}

func tdInsert(v *tdResponse, b []byte) biz.Outcome {
	var name string
	if len(v.Meta) == 1 && len(v.Meta[0]) > 0 && json.Unmarshal(v.Meta[0][0], &name) == nil &&
		name == "affected_rows" && len(v.Data) == 1 && len(v.Data[0]) == 1 && string(v.Data[0][0]) == "1" {
		return biz.Result(biz.Confirmed, "ROW_INSERTED", b)
	}
	return outcome(biz.Ambiguous, "TSDB_UNCONFIRMED")
}

func tdSchema(data [][]jsontext.Value) biz.Outcome {
	invalid := outcome(biz.Rejected, "SCHEMA_MISMATCH")
	columns := map[string]int{
		"ts": 8, "message_id": 32, "payload_digest": 64, "signature": 128,
		"payload": base64.StdEncoding.EncodedLen(biz.MaxPayload),
	}
	for _, col := range data {
		var name, kind, note string
		var size int
		if len(col) < 4 || json.Unmarshal(col[0], &name) != nil || json.Unmarshal(col[1], &kind) != nil ||
			json.Unmarshal(col[2], &size) != nil || json.Unmarshal(col[3], &note) != nil {
			return invalid
		}
		if note == "TAG" {
			continue
		}
		if minSize := columns[name]; minSize == 0 || size < minSize || !tdColumn(name, kind, note) {
			return invalid
		}
		delete(columns, name)
	}
	if len(columns) != 0 {
		return invalid
	}
	return outcome(biz.Confirmed, "SCHEMA_VERIFIED")
}

func tdColumn(name, kind, note string) bool {
	switch name {
	case "ts":
		return kind == "TIMESTAMP" && note == ""
	case "message_id":
		return kind == "VARCHAR" && note == "COMPOSITE KEY"
	default:
		return (kind == "VARCHAR" || kind == "BINARY") && note == ""
	}
}
