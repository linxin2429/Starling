package send

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"

	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

func compact(id string) string { return strings.ReplaceAll(id, "-", "") }

func objectOp(m *biz.Material) operation {
	d := &m.Config
	base := "/" + d.Bucket + "/"
	if m.Purpose == biz.ProbeOnly {
		return operation{method: http.MethodHead, path: base + d.ProbeKey}
	}
	shard := sha256.Sum256([]byte(m.ActionID))
	key := strings.Join([]string{
		d.Prefix, compact(m.TenantID), compact(m.TargetID),
		m.EventTime.UTC().Format("2006/01/02/15"), hex.EncodeToString(shard[:1]), compact(m.ActionID) + ".json",
	}, "/")
	if m.Purpose == biz.Query {
		return operation{method: http.MethodHead, path: base + key}
	}
	return operation{http.MethodPut, base + key, "application/json", m.Payload}
}

func signObject(ctx context.Context, r *http.Request, m *biz.Material, body []byte, now time.Time) error {
	if m.Purpose == biz.Send {
		r.Header.Set("If-None-Match", "*")
		r.Header.Set("X-Amz-Checksum-Sha256", base64.StdEncoding.EncodeToString(m.Digest[:]))
		r.Header.Set("X-Amz-Meta-Message-Id", m.ActionID)
		r.Header.Set("X-Amz-Meta-Payload-Digest", digest(m))
		r.Header.Set("X-Amz-Meta-Signature", m.Signature)
	} else {
		r.Header.Set("X-Amz-Checksum-Mode", "ENABLED")
	}
	sum := sha256.Sum256(body)
	hash := hex.EncodeToString(sum[:])
	r.Header.Set("X-Amz-Content-Sha256", hash)
	credentials := aws.Credentials{AccessKeyID: m.Credential.Login, SecretAccessKey: string(m.Credential.Secret)}
	err := v4.NewSigner().SignHTTP(ctx, credentials, r, hash, "s3", m.Config.Region, now.UTC(),
		func(o *v4.SignerOptions) { o.DisableURIPathEscaping = true })
	if err != nil {
		return biz.ErrEndpoint
	}
	return nil
}

func objectResult(m *biz.Material, code int, h http.Header) biz.Outcome {
	if code != http.StatusOK {
		return outcome(biz.Ambiguous, "OBJECT_STATUS")
	}
	if m.Purpose == biz.ProbeOnly {
		return outcome(biz.Confirmed, "OBJECT_VISIBLE")
	}
	for _, key := range []string{
		"X-Amz-Version-Id", "X-Amz-Meta-Message-Id", "X-Amz-Meta-Payload-Digest", "Content-Length",
	} {
		if len(h.Values(key)) > 1 {
			return outcome(biz.Ambiguous, "OBJECT_HEADERS")
		}
	}
	sum := h.Get("X-Amz-Checksum-Sha256")
	if sum == "" || len(h.Values("X-Amz-Checksum-Sha256")) != 1 {
		return outcome(biz.Ambiguous, "CHECKSUM_UNAVAILABLE")
	}
	if sum != base64.StdEncoding.EncodeToString(m.Digest[:]) {
		return outcome(biz.Conflict, "CHECKSUM_MISMATCH")
	}
	if m.Purpose == biz.Query {
		n, err := strconv.ParseInt(h.Get("Content-Length"), 10, 64)
		if err != nil || n != int64(m.Size) || h.Get("X-Amz-Meta-Message-Id") != m.ActionID ||
			h.Get("X-Amz-Meta-Payload-Digest") != digest(m) {
			return outcome(biz.Conflict, "OBJECT_MISMATCH")
		}
	}
	return biz.Result(biz.Confirmed, "OBJECT_VERIFIED", []byte(sum+"."+h.Get("X-Amz-Version-Id")))
}
