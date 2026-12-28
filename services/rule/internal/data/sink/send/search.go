package send

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"net/http"

	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// 固定存储列。载荷为规范化业务原文的 Base64，不让目标系统推断客户任意字段。
type document struct {
	Target      string `json:"target_id"`
	ID          string `json:"message_id"`
	Digest      string `json:"payload_digest"`
	Payload     []byte `json:"payload"`
	Signature   string `json:"signature"`
	EventMillis int64  `json:"event_time"`
}

func row(m *biz.Material) ([]byte, error) {
	return json.Marshal(document{
		Target: m.TargetID, ID: m.ActionID, Digest: digest(m), Payload: m.Payload,
		Signature: m.Signature, EventMillis: m.EventTime.UnixMilli(),
	})
}

func elasticOp(m *biz.Material) (operation, error) {
	base := "/" + m.Config.Index
	switch m.Purpose {
	case biz.ProbeOnly:
		return operation{method: http.MethodGet, path: base + "/_mapping"}, nil
	case biz.Query:
		return operation{method: http.MethodGet, path: base + "/_doc/" + m.ActionID +
			"?_source_includes=payload_digest"}, nil
	default:
		doc, err := row(m)
		if err != nil {
			return operation{}, err
		}
		header, err := json.Marshal(map[string]map[string]string{"create": {
			"_index": m.Config.Index,
			"_id":    m.ActionID,
		}},
			json.Deterministic(true))
		if err != nil {
			return operation{}, err
		}
		body := bytes.Join([][]byte{header, doc, nil}, []byte{'\n'})
		return operation{http.MethodPost, base + "/_bulk", "application/x-ndjson", body}, nil
	}
}

type elasticItem struct {
	Index  string         `json:"_index"`
	ID     string         `json:"_id"`
	Status int            `json:"status"`
	Error  jsontext.Value `json:"error"`
	Found  bool           `json:"found"`
	Source struct {
		Digest string `json:"payload_digest"`
	} `json:"_source"`
}

func elasticResult(m *biz.Material, code int, b []byte) biz.Outcome {
	unknown := outcome(biz.Ambiguous, "BULK_INVALID")
	if code != http.StatusOK {
		return unknown
	}
	switch m.Purpose {
	case biz.ProbeOnly:
		return mapping(m.Config.Index, b)
	case biz.Query:
		var item elasticItem
		if json.Unmarshal(b, &item) != nil || !item.Found || item.Index != m.Config.Index || item.ID != m.ActionID {
			return unknown
		}
		return compare(m, item.Source.Digest)
	default:
		var batch struct {
			Items []map[string]elasticItem `json:"items"`
		}
		if json.Unmarshal(b, &batch) != nil || len(batch.Items) != 1 || len(batch.Items[0]) != 1 {
			return unknown
		}
		item, ok := batch.Items[0]["create"]
		if !ok || item.Index != m.Config.Index || item.ID != m.ActionID {
			return unknown
		}
		return bulkResult(&item, b)
	}
}

func bulkResult(item *elasticItem, b []byte) biz.Outcome {
	switch item.Status {
	case 201:
		if len(item.Error) == 0 {
			return biz.Result(biz.Confirmed, "DOCUMENT_CREATED", b)
		}
	case 409:
		return outcome(biz.Ambiguous, "DOCUMENT_EXISTS")
	case 429:
		return outcome(biz.Retryable, "DOCUMENT_BUSY")
	case 401, 403:
		return outcome(biz.PolicyBlocked, "AUTHENTICATION")
	case 400, 404:
		return outcome(biz.Rejected, "DOCUMENT_REJECTED")
	}
	return outcome(biz.Ambiguous, "DOCUMENT_UNKNOWN")
}

func mapping(index string, b []byte) biz.Outcome {
	var data map[string]struct {
		Mapping struct {
			Properties map[string]struct {
				Type string `json:"type"`
			} `json:"properties"`
		} `json:"mappings"`
	}
	if json.Unmarshal(b, &data) == nil && len(data) == 1 {
		fields := data[index].Mapping.Properties
		if fields["payload_digest"].Type == "keyword" && fields["message_id"].Type == "keyword" &&
			fields["target_id"].Type == "keyword" && fields["payload"].Type != "" &&
			fields["signature"].Type != "" &&
			fields["event_time"].Type != "" {
			return outcome(biz.Confirmed, "MAPPING_VERIFIED")
		}
	}
	return outcome(biz.Rejected, "MAPPING_MISMATCH")
}
